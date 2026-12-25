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

--- Native dates and timestamps are carried between assignments. Only an
--- expression requiring SAS numeric units requests a numeric operand.
local intervals=require('sas2pyspark.transpilers.native_intervals')
local frames=require('sas2pyspark.transpilers.temporal_frames')
local parse_interval=require('sas2pyspark.dialects.spark_temporal').parse_interval
local py=require('sas2pyspark.transpilers.python')
local ymd=require('sas2pyspark.lexer.literals').days_to_ymd
local M={}
local parts={YEAR='year',MONTH='month',DAY='dayofmonth',QTR='quarter',WEEKDAY='dayofweek'}
local choices={MIN='least',MAX='greatest',COALESCE='coalesce'}
local compare={['=']=true,['<>']=true,['!=']=true,['^=']=true,['~=']=true,
  ['>']=true,['<']=true,['>=']=true,['<=']=true}

function M.kind(node)
  local t=node and (node.type or node.value_type)
  local kind=t and t.semantic_kind
  if kind=='date' or kind=='datetime' then return kind end
end

function M.convert(value,source,target,ctx)
  if not value or source==target then return value end
  if source=='date' then value='SAS.sas_days('..value..')'
  elseif source=='datetime' then value='SAS.sas_seconds('..value..')' end
  if target=='date' then return 'SAS.spark_date('..value..')' end
  if target=='datetime' then return 'SAS.spark_'..frames.timestamp_type(ctx)..'('..value..')' end
  return value
end

function M.shifter(kind,ctx)
  return 'SAS.shift_'..kind..(kind=='datetime' and frames.ntz(ctx) and '_ntz' or '')
end

function M.shift(kind,value,amount,ctx)
  if not value or not amount then return end
  if kind=='date' and amount:match('^%-?%d+$') then
    return py.call('F.date_add',{value,amount})
  end
  if amount:match('^%-?%d+$') then amount='F.lit('..amount..')' end
  return py.call(M.shifter(kind,ctx),{value,amount})
end

function M.difference(kind,left,right,ctx)
  if not left or not right then return end
  if kind=='date' then return py.call('F.datediff',{left,right})..'.cast("double")' end
  return py.call(frames.ntz(ctx) and 'SAS.elapsed_seconds_ntz' or 'SAS.elapsed_seconds',{left,right})
end

local function literal(node,kind,ctx)
  if node.macro_parts or type(node.value)~='number' then return end
  local days=kind=='date' and node.value or math.floor(node.value/86400)
  local y,m,d=ymd(days)
  if not y or y<1 or y>9999 then return end
  local text=('%04d-%02d-%02d'):format(y,m,d)
  if kind=='date' then return 'F.lit("'..text..'").cast("date")' end
  local micros=math.floor((node.value-86400*days)*1e6+0.5)
  if micros>=86400000000 then return end
  local seconds=micros//1000000
  local fraction=micros%1000000>0 and ('.%06d'):format(micros%1000000) or ''
  return ('F.lit("%s %02d:%02d:%02d%s").cast("%s")'):format(
    text,seconds//3600,seconds//60%60,seconds%60,fraction,frames.timestamp_type(ctx))
end

-- Preserve SAS missing ordering. In a filter NULL and false both drop a
-- record, so a lower bound can reach the Parquet reader as a bare predicate.
local function comparison(node,left,right,filter)
  local op=node.operator
  if op=='=' then return left..'.eqNullSafe('..right..')' end
  if op:find('!',1,true) or op=='^=' or op=='~=' or op=='<>' then
    return '(~'..left..'.eqNullSafe('..right..'))'
  end
  local test='('..left..' '..op..' '..right..')'
  if node.right.kind=='literal' and not node.right.macro_parts then
    if op=='>' or op=='>=' then
      return filter and test or 'F.coalesce('..test..', F.lit(False))'
    end
    return '('..test..' | '..left..'.isNull())'
  end
  if op=='>' or op=='>=' then left,right=right,left end
  local missing=left..'.isNull()'
  if op=='<' or op=='>' then missing='('..missing..' & '..right..'.isNotNull())' end
  return 'F.coalesce('..test..', '..missing..')'
end

function M.emit(node,ctx,resolve,raw,emit,predicate,filter)
  local kind,id=M.kind(node),node.function_id
  local function operand(arg,want)
    if want and arg.kind=='missing' then
      return 'F.lit(None).cast("'..(want=='date' and 'date' or frames.timestamp_type(ctx))..'")'
    end
    return M.convert(emit(arg,ctx,resolve),M.kind(arg),want,ctx)
  end
  if node.kind=='identifier' or node.kind=='variable' or node.kind=='calculated' then
    return raw(node,ctx,resolve)
  elseif node.kind=='missing' and kind then
    return operand(node,kind)
  elseif kind and (node.kind=='case' or node.kind=='conditional') then
    local lines={}
    local function add(test,result)
      local guard=predicate(test,ctx,resolve)
      local value=operand(result,kind)
      if not guard or not value then return end
      lines[#lines+1]=py.call(#lines==0 and 'F.when' or '.when',{guard,value})
      return true
    end
    local current=node
    while current and (current.kind=='case' or current.kind=='conditional') do
      if current.kind=='case' then
        for _,branch in ipairs(current.branches) do
          if not add(branch.when,branch.then_expr) then return end
        end
        current=current.else_expr
      else
        if not add(current.test,current.if_true) then return end
        current=current.if_false
      end
    end
    if current and current.kind~='missing' then
      local other=operand(current,kind)
      if not other then return end
      lines[#lines+1]=py.call('.otherwise',{other})
    end
    return '(\n    '..table.concat(lines,'\n'):gsub('\n','\n    ')..'\n)'
  elseif node.kind=='aggregate' and kind and (id=='MIN' or id=='MAX') then
    return raw(node,ctx,resolve)
  elseif node.kind=='literal' and kind then
    local value=literal(node,kind,ctx)
    if value then return value end
  elseif node.kind=='call' then
    local args=node.args
    if id=='SAS_INTNX_DYNAMIC' then id='INTNX' elseif id=='SAS_INTCK_DYNAMIC' then id='INTCK' end
    if id=='INTNX' or id=='INTCK' then
      local spec=node.resolved_signature and node.resolved_signature.interval
      if not spec and args[1].kind=='literal' then spec=parse_interval(args[1],args[2]) end
      local family=spec and spec.family
      if family=='date' or family=='datetime' then
        local values={[2]=operand(args[2],family),[3]=operand(args[3],id=='INTCK' and family or nil)}
        if args[4] and (args[4].kind~='literal' or args[4].macro_parts) then
          values[4]=operand(args[4],nil)
          if not values[4] then return end
        end
        local result=intervals.emit(id,args,values,family,frames.ntz(ctx))
        if result then return result end
      end
    elseif kind and choices[id] then
      local values={}
      for i,arg in ipairs(args) do
        values[i]=operand(arg,kind)
        if not values[i] then return end
      end
      return #values==1 and values[1] or py.call('F.'..choices[id],values)
    elseif kind and id=='IFN' then
      local test=operand(args[1],nil)
      local yes,no=operand(args[2],kind),operand(args[3],kind)
      if not test or not yes or not no then return end
      local result=py.call('F.when',{'('..test..' != 0)',yes})..'.otherwise('..no..')'
      if not args[4] then return result end
      local missing=operand(args[4],kind)
      if missing then return py.call('F.when',{'('..test..').isNull()',missing})..'.otherwise('..result..')' end
    elseif id=='DHMS' then
      local date=operand(args[1],'date')
      local h,m,s=operand(args[2],nil),operand(args[3],nil),operand(args[4],nil)
      if date and h and m and s then return M.shift('datetime',date,py.call('SAS.hms',{h,m,s}),ctx) end
    elseif (id=='TIMEPART' or id=='HOUR' or id=='MINUTE' or id=='SECOND') and M.kind(args[1])=='datetime' then
      local stamp=operand(args[1],'datetime')
      if not stamp then return end
      if id=='TIMEPART' then return 'SAS.clock_seconds('..stamp..').cast("double")' end
      if id=='SECOND' then return 'F.date_part(F.lit("SECOND"), '..stamp..').cast("double")' end
      return 'F.'..id:lower()..'('..stamp..').cast("double")'
    elseif parts[id] then
      local value=operand(args[1],'date')
      if value then return 'F.'..parts[id]..'('..value..').cast("double")' end
    elseif id=='DATEPART' then
      local value=operand(args[1],'datetime')
      if value then return 'F.to_date('..value..')' end
    elseif id=='DATE' or id=='TODAY' then return 'F.current_date()'
    elseif id=='DATETIME' then return frames.ntz(ctx) and 'F.localtimestamp()' or 'F.current_timestamp()'
    end
  elseif node.kind=='binary' then
    local op=node.operator:lower()
    local a,b=M.kind(node.left),M.kind(node.right)
    if filter and (op=='and' or op=='or') then
      local left=filter(node.left,ctx,resolve)
      local right=filter(node.right,ctx,resolve)
      if left and right then return '('..left..(op=='and' and ' & ' or ' | ')..right..')' end
    elseif a and a==b and (compare[op] or op=='-') then
      local left,right=emit(node.left,ctx,resolve),emit(node.right,ctx,resolve)
      if not left or not right then return end
      if op=='-' then return M.difference(a,left,right,ctx) end
      return comparison(node,left,right,filter)
    elseif a and node.right.kind=='missing' and compare[op] then
      local left=emit(node.left,ctx,resolve)
      if left then return comparison(node,left,operand(node.right,a),filter) end
    elseif kind and (op=='+' or op=='-') and (a==kind and not b or op=='+' and b==kind and not a) then
      local source,offset=node.left,node.right
      if not a then source,offset=offset,source end
      local value=emit(source,ctx,resolve)
      if offset.kind=='literal' and not offset.macro_parts and math.tointeger(offset.value)
          and math.abs(offset.value)<=1000000000 then
        return M.shift(kind,value,tostring(math.tointeger(offset.value)*(op=='-' and -1 or 1)),ctx)
      end
      local amount=operand(offset,nil)
      if amount and op=='-' then amount='(-('..amount..'))' end
      return M.shift(kind,value,amount,ctx)
    end
  end
  -- Numeric-only SAS kernels request their operands in days/seconds.
  return M.convert(raw(node,ctx,resolve),nil,kind,ctx)
end

return M
