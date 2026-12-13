-- MIT License
--
-- Copyright (c) 2026 Abhishek Ulayil
--
-- Permission is hereby granted, free of charge, to any person obtaining a copy
-- of this software and associated documentation files (the "Software"), to deal
-- in the Software without restriction, including without limitation the rights
-- to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
-- copies of the Software, and to permit persons to whom the Software is
-- furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in all
-- copies or substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
-- IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
-- FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
-- AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
-- LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
-- OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
-- SOFTWARE.

--- SAS date/time semantics for the sas2pyspark semantic -> SQL-neutral IR boundary.
-- No SAS parsing, SQL spelling, implicit database date arithmetic, or os.date/time.
--
-- SAS representations: date = days, time = seconds after midnight,
-- datetime = seconds, all relative to 1960-01-01 where applicable.
-- A typed input may instead have representation='native'.  The explicit
-- `SasDateToNative`, etc. IR nodes are emitted only when conversion is needed.
--
-- Initial intervals: DAY, WEEK (Sunday-based), MONTH, QTR, YEAR, plus the
-- equivalent DT-prefixed intervals for timezone-naive SAS datetime values.
-- Multipliers, shift indexes, custom intervals and time-only intervals are
-- intentionally Level-3 rather than guessed.  See registry for extension.
--
-- SQL integration: downstream IR emitter handles kind='DateOp'.  The optional
-- emit_sql only handles current-clock operations using the existing dialect
-- interface; any other operation requires dialect.render_sas_date_op(ir, opts).
-- Never pass INTCK/INTNX to a generic date_diff/date_add without proof of
-- exact SAS boundary/alignment behavior (especially WEEK and CONTINUOUS).
local D = {}

local function span_of(node)
  return type(node) == 'table' and (node.span or (node.origin and node.origin.span)) or nil
end
local function diagnostic(code, message, node, hint)
  return { code=code, severity='error', support_level=3, message=message,
    span=span_of(node), notes={}, hints=hint and { hint } or {} }
end
local function fail(code, message, node, hint)
  return nil, { diagnostic(code, message, node, hint) }
end
local function word(s)
  return type(s) == 'string' and s:match('^%s*(.-)%s*$'):upper() or nil
end
local function integer(x)
  return type(x) == 'number' and x == x and x ~= math.huge and x ~= -math.huge
     and x == math.floor(x)
end
local function numeric(x)
  return type(x) == 'number' and x == x and x ~= math.huge and x ~= -math.huge
end
local function origin(node)
  return {span=span_of(node)}
end

-- Descriptors are declarative.  Only DAY/WEEK use a fixed number of days;
-- calendar units deliberately NEVER specify approximate fixed-day lengths.
local INTERVALS = {
  DAY   = {unit='day',     family='date', period='day',       shift_period='day'},
  WEEK  = {unit='week',    family='date', period='sunday_week',shift_period='day', week_start='sunday'},
  MONTH = {unit='month',   family='date', period='month',     shift_period='month'},
  QTR   = {unit='quarter', family='date', period='quarter',   shift_period='month'},
  YEAR  = {unit='year',    family='date', period='year',      shift_period='month'},
}
for _, name in ipairs({'DAY','WEEK','MONTH','QTR','YEAR'}) do
  local t = INTERVALS[name]
  INTERVALS['DT' .. name] = {unit=t.unit, family='datetime', period=t.period,
    shift_period=t.shift_period, week_start=t.week_start}
end
D.intervals = INTERVALS

local ALIGNS = {B='BEGINNING', BEGINNING='BEGINNING', M='MIDDLE', MIDDLE='MIDDLE',
                E='END', END='END', S='SAME', SAME='SAME', SAMEDAY='SAME'}
local METHODS = {D='DISCRETE', DISC='DISCRETE', DISCRETE='DISCRETE',
                 C='CONTINUOUS', CONT='CONTINUOUS', CONTINUOUS='CONTINUOUS'}

local function string_constant(value)
  if type(value) == 'string' then return value end
  if type(value) ~= 'table' then return nil end
  local k = word(value.kind or value.tag or '')
  if k == 'LITERAL' or k == 'STRING_LITERAL' or k == 'CHARACTER_LITERAL' then
    if type(value.value) == 'string' then return value.value end
    if type(value.decoded) == 'string' then return value.decoded end
  end
  return nil
end

--- @return IntervalSpec|nil, Diagnostic[]  Always a fresh, immutable-by-convention descriptor.
function D.parse_interval_spec(value)
  local s = word(string_constant(value))
  if not s then
    return fail('FUNC-DATE-001', 'Interval must be a compile-time string constant', value,
      'Dynamic/custom interval definitions need separate runtime semantics')
  end
  local def = INTERVALS[s]
  if not def then
    return fail('FUNC-DATE-002', 'Unsupported SAS interval ' .. s, value,
      'Supported: DAY, WEEK, MONTH, QTR, YEAR and their DT-prefixed datetime forms; no multipliers or shift indexes')
  end
  return {kind='IntervalSpec', name=s, unit=def.unit, family=def.family,
    period=def.period, shift_period=def.shift_period,
    week_start=def.week_start, multiplier=1, shift_index=1}, {}
end

local function option(value, choices, default, label)
  if value == nil then return default, {} end
  local str = word(string_constant(value))
  if not str then return fail('FUNC-DATE-003', label .. ' must be a compile-time string constant', value) end
  local norm = choices[str]
  if not norm then return fail('FUNC-DATE-004', 'Unsupported ' .. label .. ': ' .. str, value) end
  return norm, {}
end

local function typed_arg(value)
  if type(value) ~= 'table' then return nil, nil end
  local t = value.value_type or value.semantic_type or value.type_descriptor or value.type
  if type(t) == 'table' then
    local k = word(t.semantic_kind or t.sas_semantic_kind or t.kind or t.name or t.sas_type)
    local rep = t.representation or value.representation
    return k, rep
  end
  return word(t), value.representation
end

local function representation(arg, expected, ctx)
  -- A normal SAS numeric annotated with a date format is a count of days,
  -- not a database DATE.  Untyped expressions are accepted as SAS numerics:
  -- SAS functions accept numeric date values without an attached FORMAT.
  local kind, rep = typed_arg(arg)
  if kind == 'DATETIME' or kind == 'TIMESTAMP' then
    if expected ~= 'datetime' then return nil, 'date/time and datetime inputs must not be mixed' end
  elseif kind == 'TIME' then
    if expected ~= 'time' then return nil, 'SAS TIME cannot be used as a date/datetime' end
  elseif kind == 'DATE' then
    if expected ~= 'date' then return nil, 'SAS DATE cannot be used as a datetime' end
  elseif kind and not ({NUMERIC=true, NUMBER=true, SAS_NUMERIC=true, INTEGER=true,
    DOUBLE=true, FLOAT=true, UNKNOWN=true})[kind] then
    return nil, 'expected a SAS numeric or semantic ' .. expected .. ' argument, found ' .. kind
  end
  if rep == nil then
    if kind == 'DATE' or kind == 'DATETIME' or kind == 'TIMESTAMP' or kind == 'TIME' then
      -- Semantic IR that uses kind=date may explicitly retain SAS storage.
      rep = (ctx and ctx.input_date_representation) or 'sas'
    else
      rep = 'sas'
    end
  end
  if rep == 'sas' or rep == 'sas_days' or rep == 'sas_seconds'
     or rep == 'sas_datetime_seconds' or rep == 'numeric' then return 'sas' end
  if rep == 'native' or rep == 'sql' then
    if not ({DATE=true,DATETIME=true,TIMESTAMP=true,TIME=true})[kind] then
      return nil, 'native date/time representation requires a semantic date/time type'
    end
    return 'native'
  end
  return nil, 'unknown date/time representation: ' .. tostring(rep)
end

local function result_representation(ctx)
  local opts = type(ctx) == 'table' and (ctx.options or ctx) or {}
  local v = opts.date_representation or opts.temporal_representation or 'sas'
  if v == 'native' or v == 'sql' then return 'native' end
  if v == 'sas' or v == 'numeric' then return 'sas' end
  return nil
end

D.registry = {
  TODAY    = {arity={0,0}, operation='current_date', result='date'},
  DATE     = {arity={0,0}, operation='current_date', result='date'},
  DATETIME = {arity={0,0}, operation='current_timestamp', result='datetime'},
  YEAR     = {arity={1,1}, operation='extract', part='year', input='date', result='integer'},
  MONTH    = {arity={1,1}, operation='extract', part='month', input='date', result='integer'},
  DAY      = {arity={1,1}, operation='extract', part='day', input='date', result='integer'},
  WEEKDAY  = {arity={1,1}, operation='extract', part='weekday', input='date', result='integer'},
  DATEPART = {arity={1,1}, operation='date_part', input='datetime', result='date'},
  TIMEPART = {arity={1,1}, operation='time_part', input='datetime', result='time'},
  MDY      = {arity={3,3}, operation='make_date', result='date'},
  DHMS     = {arity={4,4}, operation='make_datetime', result='datetime'},
  INTCK    = {arity={3,4}, operation='interval_count', result='integer'},
  INTNX    = {arity={3,4}, operation='interval_shift', result='interval'},
}

function D.lookup(name)
  return D.registry[word(name)]
end

local function is_numeric_argument(arg)
  local k = typed_arg(arg)
  return not k or ({NUMERIC=true, NUMBER=true, SAS_NUMERIC=true, INTEGER=true,
    FLOAT=true, DOUBLE=true, UNKNOWN=true})[k] == true
end

--- Resolve syntactic Call arguments into a SQL-neutral ResolvedFunction.
--- args are analyzed AST/IR expressions; string options must be literal.
function D.resolve(name, args, ctx)
  ctx = ctx or {}
  local key = word(name)
  local entry = D.registry[key]
  if not entry then return fail('FUNC-DATE-005', 'Unknown SAS date function ' .. tostring(name), ctx.call) end
  if type(args) ~= 'table' then return fail('FUNC-DATE-006', key .. ' requires an argument array', ctx.call) end
  local call = ctx.call or ctx.node or args[1]
  if #args < entry.arity[1] or #args > entry.arity[2] then
    return fail('FUNC-DATE-007', key .. ' expects ' .. entry.arity[1]
      .. (entry.arity[1] == entry.arity[2] and '' or ('–' .. entry.arity[2]))
      .. ' arguments; received ' .. #args, call)
  end
  local ctx_opts = ctx.options or ctx
  local timezone_mode = ctx_opts.datetime_timezone or ctx_opts.timezone_handling
  if timezone_mode ~= nil and timezone_mode ~= 'naive' and timezone_mode ~= 'none' then
    return fail('FUNC-DATE-022', 'Explicit timezone handling needs a timezone-aware semantic module', call)
  end
  local out_rep = result_representation(ctx)
  if not out_rep then
    return fail('FUNC-DATE-008', 'date_representation must be sas or native', call)
  end
  local result = {kind='ResolvedFunction', function_id=key, operation=entry.operation,
    args=args, result_type=entry.result, result_representation=out_rep,
    span=span_of(call), origin=origin(call), support_level=2,
    semantics={null_propagates=true, missing_semantics='sas_missing_propagation',
      timezone='naive', epoch='1960-01-01', calendar='gregorian'}}
  if key == 'INTCK' or key == 'INTNX' then
    local parse_interval=ctx.parse_interval_spec or D.parse_interval_spec
    local spec, ds = parse_interval(args[1],args[2]); if not spec then return nil, ds end
    result.interval = spec
    result.semantics.week_start = spec.week_start
    result.semantics.shift_period = spec.shift_period
    for _, pos in ipairs({2, key == 'INTCK' and 3 or nil}) do
      if pos then
        local rep, err = representation(args[pos], spec.family, ctx)
        if not rep then return fail('FUNC-DATE-009', err, args[pos]) end
        result['input' .. pos .. '_representation'] = rep
      end
    end
    if key == 'INTCK' then
      local method, ds2 = option(args[4], METHODS, 'DISCRETE', 'INTCK method')
      if not method then return nil, ds2 end
      result.method = method
      result.semantics.count_rule = method == 'DISCRETE' and 'interval_boundary_crossings'
        or 'whole_anniversaries_from_start'
    else
      if not is_numeric_argument(args[3]) then
        return fail('FUNC-DATE-010', 'INTNX increment must be numeric', args[3])
      end
      local increment_node = args[3]
      if type(increment_node) == 'table' and (increment_node.kind == 'Literal' or increment_node.kind == 'numeric_literal')
         and not integer(increment_node.value) then
        return fail('FUNC-DATE-011', 'INTNX increment must be an integer', increment_node)
      end
      local align, ds2 = option(args[4], ALIGNS, 'BEGINNING', 'INTNX alignment')
      if not align then return nil, ds2 end
      result.alignment = align
      result.result_type = spec.family
      result.semantics.boundary_alignment = align
      result.semantics.runtime_increment_must_be_integer = true
    end
  elseif entry.input then
    local rep, err = representation(args[1], entry.input, ctx)
    if not rep then return fail('FUNC-DATE-009', err, args[1]) end
    result.input1_representation = rep
  elseif key == 'DHMS' then
    local rep, err = representation(args[1], 'date', ctx)
    if not rep then return fail('FUNC-DATE-009', err, args[1]) end
    result.input1_representation = rep
    for i=2,4 do
      if not is_numeric_argument(args[i]) then
        return fail('FUNC-DATE-012', 'DHMS hours/minutes/seconds must be numeric', args[i])
      end
    end
  elseif key == 'MDY' then
    for i=1,3 do
      if not is_numeric_argument(args[i]) then
        return fail('FUNC-DATE-012', 'MDY month/day/year must be numeric', args[i])
      end
    end
  end
  return result, {}
end

local function temporal_op(op, args, properties, src)
  local node = {kind='DateOp', operation=op, args=args or {}, origin=origin(src),
    support_level=2, semantics={timezone='naive', null_propagates=true}}
  for k,v in pairs(properties or {}) do node[k]=v end
  return node
end

local function native_input(arg, family, rep)
  if rep == 'native' then return arg end
  local op = ({date='sas_days_to_date', datetime='sas_seconds_to_timestamp',
               time='sas_seconds_to_time'})[family]
  return temporal_op(op, {arg}, {result_type=family, representation='native',
    epoch='1960-01-01', numeric_origin='sas'}, arg)
end
local function output_value(node, family, rep, source)
  if family == 'integer' then return node end
  if rep == 'native' then
    node.result_type, node.representation = family, 'native'
    return node
  end
  local op = ({date='date_to_sas_days', datetime='timestamp_to_sas_seconds',
               time='time_to_sas_seconds'})[family]
  return temporal_op(op, {node}, {result_type='numeric', semantic_kind=family,
    representation='sas', epoch='1960-01-01'}, source)
end

--- Return an IRExpr with explicit date operations, NEVER generated SQL.
function D.lower(call, ctx)
  if type(call) ~= 'table' then return fail('FUNC-DATE-013', 'Expected a resolved or source Call node', call) end
  ctx = ctx or {}
  local r, ds
  if call.kind == 'ResolvedFunction' then
    r = call
  else
    local opts={}
    for k,v in pairs(ctx) do opts[k]=v end
    opts.call=call
    r, ds = D.resolve(call.function_id or call.name, call.args, opts)
    if not r then return nil, ds end
  end
  local a, op, new_args = r.args, r.operation, {}
  if op == 'interval_count' or op == 'interval_shift' then
    new_args[1] = native_input(a[2], r.interval.family, r.input2_representation)
    if op == 'interval_count' then
      new_args[2] = native_input(a[3], r.interval.family, r.input3_representation)
    else new_args[2] = a[3] end
  elseif op == 'extract' or op == 'date_part' or op == 'time_part' then
    new_args[1] = native_input(a[1], op == 'extract' and 'date' or 'datetime', r.input1_representation)
  elseif op == 'make_datetime' then
    new_args[1] = native_input(a[1], 'date', r.input1_representation)
    for i=2,4 do new_args[i]=a[i] end
  else
    for i=1,#a do new_args[i]=a[i] end
  end
  local out = temporal_op(op, new_args, {
    function_id=r.function_id, interval=r.interval, method=r.method, alignment=r.alignment,
    part=D.registry[r.function_id].part, result_type=r.result_type,
    representation=(r.result_type == 'integer' and 'sas' or 'native'),
    value_type={kind=r.result_type}, semantic_rules=r.semantics,
    require_runtime_integer=op == 'interval_shift',
    invalid_calendar_date='sas_ordinary_numeric_missing',
  }, r)
  if op == 'interval_count' or op == 'extract' then return out, {} end
  return output_value(out, r.result_type, r.result_representation, r), {}
end

-- Pure proleptic-Gregorian reference implementation for testing and
-- constant evaluation. Hinnant civil/serial calendar arithmetic, shifted to
-- the SAS epoch; does not consult the OS, locale or host timezone.
local function leap(y) return y%4==0 and (y%100~=0 or y%400==0) end
local function days_in_month(y,m)
  local ds={31,28,31,30,31,30,31,31,30,31,30,31}
  return ds[m] and (m==2 and leap(y) and 29 or ds[m])
end
local function civil_to_unix_days(y,m,d)
  y=y-(m<=2 and 1 or 0)
  local era=math.floor(y/400)
  local yoe=y-era*400
  local doy=math.floor((153*(m+(m>2 and -3 or 9))+2)/5)+d-1
  local doe=yoe*365+math.floor(yoe/4)-math.floor(yoe/100)+doy
  return era*146097+doe-719468
end
local SAS_OFFSET = civil_to_unix_days(1960,1,1)
local function from_unix_days(n)
  local z=n+719468
  local era=math.floor(z/146097)
  local doe=z-era*146097
  local yoe=math.floor((doe-math.floor(doe/1460)+math.floor(doe/36524)-math.floor(doe/146096))/365)
  local y=yoe+era*400
  local doy=doe-(365*yoe+math.floor(yoe/4)-math.floor(yoe/100))
  local mp=math.floor((5*doy+2)/153)
  local d=doy-math.floor((153*mp+2)/5)+1
  local m=mp+(mp<10 and 3 or -9)
  y=y+(m<=2 and 1 or 0)
  return y,m,d
end
local function civil_to_sas(y,m,d) return civil_to_unix_days(y,m,d)-SAS_OFFSET end
local function sas_to_civil(n) return from_unix_days(n+SAS_OFFSET) end

D.calendar = {}
function D.calendar.sas_days(y,m,d)
  if not integer(y) or not integer(m) or not integer(d)
     or m<1 or m>12 or d<1 or d>(days_in_month(y,m) or 0) then
    return fail('FUNC-DATE-014', 'Invalid calendar date for MDY')
  end
  return civil_to_sas(y,m,d), {}
end
function D.calendar.ymd(days)
  if not integer(days) then return fail('FUNC-DATE-015', 'Expected an integer SAS date day count') end
  local y,m,d=sas_to_civil(days)
  return {year=y,month=m,day=d}, {}
end
-- MDY returns ordinary SAS numeric missing for invalid calendar components.
-- A rejected DATE literal and an invalid runtime MDY call are different cases.
function D.calendar.mdy(m,d,y)
  local days=D.calendar.sas_days(y,m,d)
  if days ~= nil then return days, {} end
  return {kind='MissingValue',family='numeric',code='.',is_special=false}, {}
end
function D.calendar.extract(part, days)
  if not integer(days) then return fail('FUNC-DATE-015', 'Expected integer SAS date days') end
  local y,m,d=sas_to_civil(days)
  local key=word(part)
  if key=='YEAR' then return y, {} end
  if key=='MONTH' then return m, {} end
  if key=='DAY' then return d, {} end
  if key=='WEEKDAY' then return (days + 5) % 7 + 1, {} end
  return fail('FUNC-DATE-023', 'Unsupported calendar field ' .. tostring(part))
end
function D.calendar.dhms(date_days,hours,minutes,seconds)
  if not integer(date_days) or not numeric(hours) or not numeric(minutes) or not numeric(seconds) then
    return fail('FUNC-DATE-024', 'DHMS expects integer SAS days and finite numeric hours/minutes/seconds')
  end
  -- Carry/borrow across midnight intentionally: DHMS does not clip H/M/S.
  return date_days*86400+hours*3600+minutes*60+seconds, {}
end
function D.calendar.datepart(seconds)
  if not numeric(seconds) then return fail('FUNC-DATE-016', 'Expected a SAS datetime in seconds') end
  return math.floor(seconds/86400), {}
end
function D.calendar.timepart(seconds)
  if not numeric(seconds) then return fail('FUNC-DATE-016', 'Expected a SAS datetime in seconds') end
  return seconds-math.floor(seconds/86400)*86400, {}
end

local function ordinal(spec, date_days)
  local unit=spec.unit
  if unit=='day' then return date_days end
  if unit=='week' then return math.floor((date_days+5)/7) end -- 27DEC1959 is week 0
  local y,m=sas_to_civil(date_days)
  if unit=='month' then return y*12+m-1 end
  if unit=='quarter' then return y*4+math.floor((m-1)/3) end
  return y
end
local function begin_day(spec, index)
  local unit=spec.unit
  if unit=='day' then return index end
  if unit=='week' then return index*7-5 end
  if unit=='year' then return civil_to_sas(index,1,1) end
  if unit=='quarter' then return civil_to_sas(math.floor(index/4), index%4*3+1, 1) end
  local year=math.floor(index/12)
  return civil_to_sas(year, (index-year*12)+1, 1)
end
local function aligned_same_day(spec, from_date, n)
  if spec.unit=='day' then return from_date+n end
  if spec.unit=='week' then return from_date+7*n end
  local y,m,d=sas_to_civil(from_date)
  local count=spec.unit=='month' and n or spec.unit=='quarter' and n*3 or n*12
  local shifted=y*12+(m-1)+count
  local ny=math.floor(shifted/12)
  local nm=shifted-ny*12+1
  return civil_to_sas(ny,nm,math.min(d,days_in_month(ny,nm)))
end
local function normalized_spec(interval)
  if type(interval)=='table' and interval.kind=='IntervalSpec' then
    -- Rebuild from the canonical registry to prevent forged/mutated specs.
    return D.parse_interval_spec(interval.name)
  end
  return D.parse_interval_spec(interval)
end
local function intnx_raw(spec, start, increment, alignment)
  local is_dt=spec.family=='datetime'
  local date=is_dt and math.floor(start/86400) or start
  local idx=ordinal(spec, date)+increment
  if alignment=='SAME' then
    local d=aligned_same_day(spec,date,increment)
    return is_dt and d*86400+(start-date*86400) or d
  end
  local begin=begin_day(spec,idx)
  local next_begin=begin_day(spec,idx+1)
  if alignment=='BEGINNING' then return is_dt and begin*86400 or begin end
  if alignment=='END' then return is_dt and next_begin*86400-1 or next_begin-1 end
  local mid=math.floor((begin+next_begin-1)/2)
  if is_dt then
    -- Datetime alignment uses seconds (the midpoint of the first/last second).
    return math.floor(((begin*86400)+((next_begin*86400)-1))/2)
  end
  return mid
end

--- Pure reference evaluation in SAS numeric representation; `WEEK` begins Sunday.
function D.calendar.intnx(interval, start, increment, alignment)
  local spec, ds=normalized_spec(interval); if not spec then return nil, ds end
  if not numeric(start) or not integer(increment) then
    return fail('FUNC-DATE-017', 'INTNX requires a numeric start and integer increment')
  end
  if spec.family=='date' and not integer(start) then
    return fail('FUNC-DATE-018', 'Date interval start must be integral SAS days')
  end
  local align, ad=option(alignment,ALIGNS,'BEGINNING','INTNX alignment')
  if not align then return nil, ad end
  return intnx_raw(spec,start,increment,align), {}
end
function D.calendar.intck(interval, start_value, end_value, method)
  local spec, ds=normalized_spec(interval); if not spec then return nil, ds end
  if not numeric(start_value) or not numeric(end_value) then
    return fail('FUNC-DATE-019', 'INTCK requires numeric start and end values')
  end
  if spec.family=='date' and (not integer(start_value) or not integer(end_value)) then
    return fail('FUNC-DATE-018', 'Date interval arguments must be integral SAS days')
  end
  local m, md=option(method,METHODS,'DISCRETE','INTCK method')
  if not m then return nil, md end
  local a=spec.family=='datetime' and math.floor(start_value/86400) or start_value
  local b=spec.family=='datetime' and math.floor(end_value/86400) or end_value
  local estimate=ordinal(spec,b)-ordinal(spec,a)
  if m=='DISCRETE' or start_value==end_value then return estimate, {} end
  -- Anniversary counting, oriented from START (not symmetric for month-end).
  -- At most a small adjustment to the calendar-boundary estimate is needed.
  local n=estimate
  if end_value>start_value then
    while n>0 and intnx_raw(spec,start_value,n,'SAME')>end_value do n=n-1 end
    while intnx_raw(spec,start_value,n+1,'SAME')<=end_value do n=n+1 end
  else
    while n<0 and intnx_raw(spec,start_value,n,'SAME')<end_value do n=n+1 end
    while intnx_raw(spec,start_value,n-1,'SAME')>=end_value do n=n-1 end
  end
  return n, {}
end

-- Optional clock-only emission bridge.  SQL renderers should implement
-- render_sas_date_op for *all* other DateOp nodes and for SAS epoch wrappers.
-- Dialect methods here follow the adapters' colon-call protocol.
function D.emit_sql(ir, dialect, opts)
  if type(ir) ~= 'table' or ir.kind~='DateOp' then
    return fail('FUNC-DATE-020', 'emit_sql requires DateOp IR', ir)
  end
  if type(dialect) ~= 'table' then
    return fail('DIA-DATE-001', 'Date IR emission requires a concrete dialect', ir)
  end
  if type(dialect.render_sas_date_op)=='function' then
    local sql, err=dialect:render_sas_date_op(ir,opts or {})
    if type(sql)=='string' and sql~='' then return sql, {} end
    if err then return nil, {err} end
  end
  if ir.operation=='current_date' and ir.representation=='native'
    and type(dialect.current_date)=='function' then
    local sql, err=dialect:current_date()
    if sql then return sql, {} end
    return nil, {err or diagnostic('DIA-DATE-002','current_date could not be rendered',ir)}
  end
  if ir.operation=='current_timestamp' and ir.representation=='native'
    and type(dialect.current_timestamp)=='function'
    and type(dialect.render_type)=='function' and type(dialect.cast)=='function' then
    -- Make SQL's zoned/current timestamp into a naive wall-clock timestamp.
    -- Database session local timezone must match the SAS runtime convention.
    local raw, err=dialect:current_timestamp()
    if not raw then return nil,{err or diagnostic('DIA-DATE-002','No current timestamp primitive',ir)} end
    local target, terr=dialect:render_type({kind='datetime',timezone='none'})
    if not target then return nil,{terr or diagnostic('DIA-DATE-002','No naive datetime SQL type',ir)} end
    local sql, cerr=dialect:cast(raw,target)
    if sql then return sql,{} end
    return nil,{cerr or diagnostic('DIA-DATE-002','Cannot cast to timezone-naive datetime',ir)}
  end
  return fail('DIA-DATE-003', 'Dialect requires render_sas_date_op for '
    .. tostring(ir.operation) .. ' (including epoch conversions and SAS interval rules)', ir)
end

return D
