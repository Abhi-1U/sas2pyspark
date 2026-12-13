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

--- SAS DATA-step character functions: semantic resolution and SQL-neutral lowering.
---
--- Public API: registry, lookup, resolve, lower.
--- Optional emission bridge: registry[NAME].emit(sql_args, call, ctx) for the
--- existing sas2pyspark.sql.expressions emitter. SQL is constructed ONLY there,
--- after semantic resolution. Dialect-specific facilities are invoked via
--- :substring, :position, :concat and :render_character_operation hooks.
---
--- IMPORTANT: A character value can be right-padded to a declared SAS byte
--- length. The optimizer/assignment lowering must preserve result_type.length,
--- the result_length rule, and the assignment_padding metadata. It must NOT
--- treat VARCHAR trimming or Oracle's empty-string-to-NULL as harmless.
--- @module sas2pyspark.functions.character
local C = { registry = {} }

local function diagnostic(code, message, node, hint, level)
  return {code = code, severity = 'error', support_level = level or 3,
    message = message, span = node and (node.span or (node.origin and node.origin.span)),
    notes = {}, hints = hint and {hint} or {}}
end

local function push(diags, code, message, node, hint)
  diags[#diags + 1] = diagnostic(code, message, node, hint)
end

local function kind_of(t)
  if type(t) == 'string' then return t:lower() end
  if type(t) ~= 'table' then return nil end
  local k = t.family or t.sas_type or t.kind or t.type or t.name
  return type(k) == 'string' and k:lower() or nil
end

local CHARACTER = {character=true, char=true, varchar=true, string=true, text=true}
local NUMERIC = {numeric=true, number=true, integer=true, float=true,
  float64=true, double=true, sas_numeric=true, decimal=true}
local function is_char(t) return CHARACTER[kind_of(t)] == true end
local function is_num(t) return NUMERIC[kind_of(t)] == true end
local function width_of(t)
  if type(t) ~= 'table' then return nil end
  local n = t.length or t.byte_length or t.sas_length
  if type(n) == 'number' and n >= 1 and n == math.floor(n) then return n end
end
local function is_integer(n)
  return type(n) == 'number' and n == n and n ~= math.huge and n ~= -math.huge
     and n == math.floor(n)
end
local function lit_value(x)
  if type(x) ~= 'table' then return nil, false end
  if x.kind == 'Literal' or x.kind == 'literal' or x.tag == 'literal'
      or x.is_constant == true then
    if x.value ~= nil then return x.value, true end
  end
  if x.constant_value ~= nil then return x.constant_value, true end
  if x.literal_value ~= nil then return x.literal_value, true end
  return nil, false
end
local function value_at(ctx, types, i)
  local v = type(ctx) == 'table' and type(ctx.arg_values) == 'table'
       and ctx.arg_values[i] or nil
  if v ~= nil then return v, true end
  return lit_value(types[i])
end
local function proper_name(name)
  return type(name) == 'string' and name:upper() or nil
end

-- Result-length rules are DATA-step *variable attributes*, NOT promises about
-- current nonblank content. Assignment may truncate/pad the expression.
local SPECS = {
  UPCASE  = {min=1,max=1,args={'char'},op='sas_upcase',len='first',
             blank='preserve_padded', case_sensitive=true},
  LOWCASE = {min=1,max=1,args={'char'},op='sas_lowcase',len='first',
             blank='preserve_padded', case_sensitive=true},
  SUBSTR  = {min=2,max=3,args={'char','num','num'},op='sas_substr',len='first',
             blank='substring', may_empty=true},
  SUBSTRN = {min=2,max=3,args={'char','num','num'},op='sas_substrn',len='first',
             blank='substring_zero_length', may_empty=true},
  TRIM    = {min=1,max=1,args={'char'},op='sas_trim',len='first',
             blank='single_blank_if_all_blank', trailing='remove'},
  STRIP   = {min=1,max=1,args={'char'},op='sas_strip',len='first',
             blank='zero_length_if_all_blank', trailing='remove', leading='remove',may_empty=true},
  COMPRESS= {min=1,max=3,args={'char','char','char'},op='sas_compress',len='first',
             blank='zero_length_if_all_removed',may_empty=true,modifier_arg=3},
  SCAN    = {min=2,max=4,args={'char','num','char','char'},op='sas_scan',len='scan',
             blank='single_blank_if_no_word',modifier_arg=4},
  FIND    = {min=2,max=4,args={'char','char','char','num'},op='sas_find',len='numeric',
             not_found=0,modifier_arg=3,search_sensitive=true},
  TRANWRD = {min=3,max=3,args={'char','char','char'},op='sas_tranwrd',len='200',
             blank='empty_replacement_becomes_single_blank',search_sensitive=true},
  CAT     = {min=1,max=math.huge,args={'char'},repeat_arg='char',op='sas_cat',len='200',
             blank='preserve_all_blanks'},
  CATS    = {min=1,max=math.huge,args={'char'},repeat_arg='char',op='sas_cats',len='200',
             blank='strip_each',may_empty=true},
  CATT    = {min=1,max=math.huge,args={'char'},repeat_arg='char',op='sas_catt',len='200',
             blank='trim_each',may_empty=true},
  CATX    = {min=2,max=math.huge,args={'char','char'},repeat_arg='char',
             op='sas_catx',len='200',blank='strip_and_skip_blank_items',may_empty=true},
}

local MODIFIER_ALPHABET = {
  COMPRESS = 'acdfghiklnopstuwx',
  SCAN = 'abcdfghiklmnopqrstuwx',
  FIND = 'it',
}

local function parse_modifiers(name, input, ds, node)
  if input == nil then return '', {} end
  if type(input) == 'table' then
    if input.dynamic or input.known == false then
      push(ds,'FUNC-CHAR-004',name..' requires a compile-time modifier string',node)
      return nil
    end
    -- {value='it'}, {literal='it'}, or a typed Literal node.
    local value, known = lit_value(input)
    if not known then value = input.value or input.literal end
    input = value
  end
  if type(input) ~= 'string' then
    push(ds,'FUNC-CHAR-004',name..' requires a literal string of modifiers',node)
    return nil
  end
  local allowed = MODIFIER_ALPHABET[name]
  local flags = {}
  for i=1,#input do
    local c = input:sub(i,i):lower()
    if c ~= ' ' then
      if not allowed:find(c,1,true) then
        push(ds,'FUNC-CHAR-005',name..' has an unknown modifier: '..c,node)
      elseif flags[c] then
        -- SAS ignores duplicate modifiers; preserve normalized unique flags.
      else
        flags[c]=true
      end
    end
  end
  local sorted={}
  for ch in pairs(flags) do sorted[#sorted+1]=ch end
  table.sort(sorted)
  return table.concat(sorted),flags
end

local function has_renderer(ctx)
  return type(ctx) == 'table' and type(ctx.dialect) == 'table'
    and type(ctx.dialect.render_character_operation) == 'function'
end
local function empty_is_null(ctx)
  local d = ctx and ctx.dialect
  if type(d) ~= 'table' then return false end
  if type(d.capability) == 'function' then
    return d:capability('empty_string_is_null') == true
  end
  return d.capabilities and d.capabilities.empty_string_is_null == true
end
local function has_arg(ctx, name)
  local v = ctx and ctx[name]
  return v == true or (ctx and ctx.character_semantics_verified == true)
end
local function byte_indexing_proven(ctx)
  return ctx and (ctx.single_byte_character_encoding_verified == true
    or ctx.character_indexing_verified == true
    or ctx.character_semantics_verified == true)
end
local function storage_proven(ctx)
  return ctx and (ctx.character_storage == 'sas_fixed_padded'
    or ctx.character_storage == 'right_padded'
    or ctx.character_storage == 'sas_padded'
    or ctx.character_values_are_padded == true
    or ctx.character_semantics_verified == true)
end

local function result_length(spec, types, ctx)
  if spec.len == 'numeric' then return nil, 'numeric' end
  if spec.len == '200' then return 200, 'sas_default_200_bytes' end
  if spec.len == 'scan' then
    -- SAS 9.4 changed the DATA-step default: SCAN now inherits the first
    -- argument's length. SAS 9.3 and earlier defaulted to 200 bytes.
    local version = ctx.sas_version or '9.4'
    if version == '9.3' then return 200, 'sas_93_scan_default_200_bytes' end
    if version ~= '9.4' then return nil, 'unknown_scan_length' end
  end
  return width_of(types[1]), 'first_argument_length'
end

--- Look up a function definition by SAS's case-insensitive name.
function C.lookup(name)
  return C.registry[proper_name(name)]
end

--- Resolve types, SAS-length attributes, fixed-padding requirements, modifiers,
--- and translation safety. Returns even Level-3 metadata for tooling/debugging;
--- C.lower will refuse to emit IR when Level 3 diagnostics exist.
--- @param name string
--- @param arg_types table[] typed semantic descriptors in argument order
--- @param modifiers? string|table {value=literal} / {dynamic=true}
--- @param ctx? table {dialect, arg_values, character_storage,
---                 case_mapping_verified, search_collation_verified, ...}
--- @return table|nil, table Diagnostic[]
function C.resolve(name, arg_types, modifiers, ctx)
  ctx = ctx or {}
  local ds={}
  local key=proper_name(name)
  local def=key and SPECS[key]
  if not def then
    push(ds,'FUNC-CHAR-001','Unsupported SAS character function '..tostring(name),ctx.call)
    return nil,ds
  end
  if type(arg_types)~='table' then
    push(ds,'FUNC-CHAR-002',key..' requires an ordered arg_types array',ctx.call)
    return nil,ds
  end
  local n=#arg_types
  if n<def.min or n>def.max then
    push(ds,'FUNC-CHAR-002',key..' expects '..def.min..' to '..
       (def.max==math.huge and 'many' or tostring(def.max))..' arguments, got '..n,ctx.call)
  end
  for i=1,n do
    local expected=def.args[i] or def.repeat_arg
    local t=arg_types[i]
    if expected=='char' and not is_char(t) then
      push(ds,'FUNC-CHAR-003',key..' argument '..i..' requires SAS character type, got '..tostring(kind_of(t)),ctx.call,
         'Do not implicitly use SQL CAST for SAS BEST32 numeric-to-character conversion.')
    elseif expected=='num' and not is_num(t) then
      push(ds,'FUNC-CHAR-003',key..' argument '..i..' requires SAS numeric type',ctx.call)
    end
  end
  local mod_arg=def.modifier_arg
  local supplied_mods=modifiers
  if mod_arg and supplied_mods==nil and n>=mod_arg then
    local v,known=value_at(ctx,arg_types,mod_arg)
    if known then supplied_mods=v else supplied_mods={dynamic=true} end
  end
  if not mod_arg and supplied_mods~=nil then
    push(ds,'FUNC-CHAR-004',key..' does not accept modifiers',ctx.call)
  end
  local normalized, flags='',{}
  if mod_arg then normalized,flags=parse_modifiers(key,supplied_mods,ds,ctx.call) end
  if not normalized then normalized='' end

  -- Structural checks: acknowledge every requested modifier even when the
  -- renderer cannot implement it (never silently drop COMPRESS / SCAN flags).
  if key=='COMPRESS' and normalized~='' then
    -- O only changes caching/performance; all other flags affect values.
    local non_o=normalized:gsub('o','')
    if non_o~='' then
      push(ds,'FUNC-CHAR-006','COMPRESS modifiers '..normalized..' require a modifier-aware dialect implementation',ctx.call)
    end
  elseif key=='SCAN' and normalized~='' then
    push(ds,'FUNC-CHAR-006','SCAN modifiers '..normalized..' require a modifier-aware dialect implementation',ctx.call)
  elseif key=='FIND' and normalized~='' and not has_arg(ctx,'search_collation_verified') then
    push(ds,'FUNC-CHAR-006','FIND modifiers require a proven SAS-compatible search/collation mapping',ctx.call)
  end

  local values={}
  for i=1,n do
    local v,known=value_at(ctx,arg_types,i)
    values[i]={value=v,known=known}
  end
  local width,rule=result_length(def,arg_types,ctx)
  if def.len=='scan' and rule=='unknown_scan_length' then
    push(ds,'FUNC-CHAR-007','SCAN requires sas_version=9.4 or 9.3 to determine DATA-step result length',ctx.call)
  elseif (def.len=='first' or def.len=='scan') and not width then
    push(ds,'FUNC-CHAR-007',key..' needs first-argument SAS byte length for result type inference',ctx.call)
  end
  if not storage_proven(ctx) then
    push(ds,'FUNC-CHAR-008',key..' needs verified right-padded SAS character storage semantics',ctx.call,
       'Set character_storage=sas_fixed_padded only after loading/padding values to their declared width.')
  end
  if def.case_sensitive and not has_arg(ctx,'case_mapping_verified') then
    push(ds,'FUNC-CHAR-009',key..' case conversion depends on SAS TRANTAB/locale; SQL mapping must be verified',ctx.call)
  end
  if def.search_sensitive and not has_arg(ctx,'search_collation_verified') then
    push(ds,'FUNC-CHAR-010',key..' needs a verified case-sensitive, character-exact SQL search collation',ctx.call)
  end
  if (key=='SUBSTR' or key=='SUBSTRN' or key=='FIND' or
      key=='SCAN' or key=='COMPRESS' or key=='TRANWRD') and
      not byte_indexing_proven(ctx) then
    push(ds,'FUNC-CHAR-017',key..' uses SAS byte-oriented character semantics; SQL character/regex indexing must be verified',ctx.call,
      'Prove single-byte encoding or supply a byte-equivalent dialect implementation.')
  end

  if key=='SUBSTR' or key=='SUBSTRN' then
    local p,l=values[2],values[3]
    if not p or not p.known or not is_integer(p.value) then
      push(ds,'FUNC-CHAR-011',key..' currently requires a provable integral constant start position',ctx.call)
    elseif key=='SUBSTR' and (p.value<1 or (width and p.value>width)) then
      push(ds,'FUNC-CHAR-012','SUBSTR invalid start would set SAS _ERROR_; refusing SQL-only approximation',ctx.call)
    elseif key=='SUBSTRN' and p.value<1 then
      push(ds,'FUNC-CHAR-012','SUBSTRN nonpositive start needs offset/length adjustment, not SQL SUBSTRING',ctx.call)
    end
    if n==3 then
      if not l or not l.known or not is_integer(l.value) then
        push(ds,'FUNC-CHAR-011',key..' currently requires a provable integral constant substring length',ctx.call)
      elseif key=='SUBSTR' and (l.value<=0 or (width and p and p.known and p.value+l.value-1>width)) then
        push(ds,'FUNC-CHAR-012','SUBSTR invalid length would set SAS _ERROR_; refusing SQL-only approximation',ctx.call)
      elseif key=='SUBSTRN' and l.value<=0 then
        push(ds,'FUNC-CHAR-012','SUBSTRN nonpositive length produces a zero-length result; needs an explicit adapter',ctx.call)
      end
    end
    -- SQL Server's primitive needs a definite length even when SAS omits it.
    if n==2 and not width then
      push(ds,'FUNC-CHAR-007','SUBSTR without length needs first-argument width to satisfy all target dialects',ctx.call)
    end
  elseif key=='SCAN' then
    if not values[2] or not values[2].known or not is_integer(values[2].value) or values[2].value==0 then
      push(ds,'FUNC-CHAR-011','SCAN word number needs a nonzero integral constant',ctx.call)
    end
    if n<3 or not values[3].known or type(values[3].value)~='string'
       or #values[3].value~=1 then
      push(ds,'FUNC-CHAR-013','SCAN portable subset requires an explicit one-character literal delimiter',ctx.call)
    end
    if not has_renderer(ctx) then
      push(ds,'FUNC-CHAR-014','SCAN requires a dialect render_character_operation adapter for delimiter and empty-word rules',ctx.call)
    end
  elseif key=='COMPRESS' then
    if n>=2 and (not values[2].known or type(values[2].value)~='string') then
      push(ds,'FUNC-CHAR-013','COMPRESS characters must be a compile-time string or use a dialect adapter',ctx.call)
    end
    if n==2 and values[2].known and values[2].value~=' ' and not has_renderer(ctx) then
      push(ds,'FUNC-CHAR-014','COMPRESS arbitrary character sets require a dialect adapter',ctx.call)
    end
    if n==3 and normalized:gsub('o','')~='' and not has_renderer(ctx) then
      push(ds,'FUNC-CHAR-014','COMPRESS modifiers require a dialect adapter',ctx.call)
    end
  elseif key=='FIND' then
    if n>=4 and (not values[4].known or not is_integer(values[4].value) or values[4].value<=0) then
      push(ds,'FUNC-CHAR-011','FIND startpos must be a provable positive integer for simple lowering',ctx.call)
    end
    if n>=3 and normalized~='' and not has_renderer(ctx) then
      push(ds,'FUNC-CHAR-014','FIND modifiers require a dialect-aware operation',ctx.call)
    end
    if values[2] and values[2].known and values[2].value=='' then
      push(ds,'FUNC-CHAR-013','FIND empty search argument requires an explicit SAS behavior adapter',ctx.call)
    end
  elseif key=='TRANWRD' then
    if not values[2].known or type(values[2].value)~='string' or values[2].value=='' then
      push(ds,'FUNC-CHAR-013','TRANWRD target must be a nonempty literal or a proven-nonempty expression',ctx.call)
    end
    if not values[3].known or type(values[3].value)~='string' then
      push(ds,'FUNC-CHAR-013','TRANWRD dynamic replacement might be zero-length; requires a SAS-aware renderer',ctx.call)
    end
  end

  local possibly_empty = def.may_empty == true
  -- A positive in-bounds substring of a right-padded, nonempty SAS character
  -- value is never zero-length. This allows a proven-safe Oracle SUBSTR.
  if (key=='SUBSTR' or key=='SUBSTRN') and width then
    local p=values[2] and values[2].value
    local l=values[3] and values[3].value
    if is_integer(p) and p>=1 and p<=width and (n==2 or
       (is_integer(l) and l>=1)) then
      possibly_empty=false
    end
  end
  if empty_is_null(ctx) and possibly_empty then
    push(ds,'FUNC-CHAR-015',key..' can produce zero-length character values; Oracle treats empty string as NULL',ctx.call,
      'Use a proven sentinel/length-aware representation implemented in the target dialect; this module does not invent one.')
  end

  local rt = def.len=='numeric' and {kind='numeric',sas_type='numeric'} or {
    kind='character',sas_type='character', length=width, fixed_length=true,
    unit='bytes', padding='right_to_declared_length'}
  local resolved={
    kind='ResolvedFunction', name=key, operation=def.op, signature=def,
    arg_types=arg_types, argument_values=values, modifier_flags=flags,
    modifiers=normalized, result_type=rt,
    result_length={rule=rule, length=width, sas_version=ctx.sas_version or '9.4', assignment_override=ctx.assignment_length,
      padding='right_to_declared_length', truncation='at_assignment', unit='SAS_bytes'},
    semantics={input_padding='sas_fixed_length',
      output_padding='on_assignment', blank_behavior=def.blank,
      trailing_blanks=def.trailing or 'preserve_unless_function_specific',
      leading_blanks=def.leading or 'preserve_unless_function_specific',
      not_found_result=def.not_found, sas_1_based_indexing=key=='SUBSTR' or
        key=='SUBSTRN' or key=='FIND' or key=='SCAN',
      sas_length_is_bytes=true, modifiers=normalized},
    requirements={padded_input=true, verified_byte_indexing=(key=='SUBSTR' or key=='SUBSTRN' or key=='FIND' or key=='SCAN' or key=='COMPRESS' or key=='TRANWRD'),
      verified_case_mapping=def.case_sensitive==true,
      verified_search_collation=def.search_sensitive==true,
      oracle_zero_length_guard=possibly_empty},
    support_level=#ds==0 and ((key=='SCAN' or key=='CATX') and 2 or 1) or 3,
  }
  return resolved,ds
end

--- Convert analyzed IR Call to a SQL-neutral CharacterOperation.
--- Caller may pass ctx.arg_types, ctx.arg_values; otherwise Literal and typed
--- IR arguments are inspected. Never convert raw SAS source text into SQL.
function C.lower(call,ctx)
  ctx=ctx or {}
  if type(call)~='table' or type(call.args)~='table' then
    return nil,{diagnostic('FUNC-CHAR-016','Expected a typed Call with arguments',call)}
  end
  local args=call.args
  local types={}
  local vals={}
  for i,arg in ipairs(args) do
    types[i]=(ctx.arg_types and ctx.arg_types[i]) or
       (type(arg)=='table' and (arg.value_type or arg.semantic_type or arg.inferred_type or arg.type))
    if not types[i] then
      local v,known=lit_value(arg)
      if known then types[i]={kind=type(v)=='number' and 'numeric' or 'character',
        length=type(v)=='string' and math.max(#v,1) or nil} end
    end
    local v,known=lit_value(arg)
    if known then vals[i]=v end
  end
  local newctx={}
  for k,v in pairs(ctx) do newctx[k]=v end
  if newctx.arg_values==nil then newctx.arg_values=vals end
  newctx.call=call
  local resolved,ds=C.resolve(call.function_id or call.name,types,call.modifiers,newctx)
  if not resolved or resolved.support_level==3 then return nil,ds end
  local ir={kind='CharacterOperation', operation=resolved.operation,
    name=resolved.name, args=args, result_type=resolved.result_type,
    type=resolved.result_type, semantics=resolved.semantics,
    result_length=resolved.result_length, requirements=resolved.requirements,
    resolved_function=resolved, support_level=resolved.support_level,
    origin=call.origin or (call.span and {span=call.span})}
  return ir,ds
end

-- Existing expressions.lua extension bridge. This is an *emitter*, not part of
-- semantic lowering; it accepts only SQL fragments emitted from typed child IR.
local function render_error(ds, err, op, node)
  if type(err)=='table' and err.code then
    ds[#ds+1]={code=err.code,severity=err.severity or 'error',support_level=3,
       message=err.message,span=node and (node.span or node.origin and node.origin.span),
       notes=err.notes or {},hints=err.hints or {}}
  else
    push(ds,'DIA-001',op..' could not be rendered by the target dialect',node)
  end
end
local function render_dialect(d, method, args, ds, node)
  if type(d[method])~='function' then
    push(ds,'DIA-001','Dialect has no '..method..' primitive',node)
    return nil
  end
  local sql,err=d[method](d,table.unpack(args))
  if not sql then render_error(ds,err,method,node) end
  return sql
end
local function emit_sql(r,args,ctx,node,ds)
  local dialect=ctx.dialect
  if type(dialect)~='table' then
    push(ds,'DIA-001','Character function emission needs a dialect object',node)
    return nil
  end
  for i,v in ipairs(args or {}) do
    if type(v)~='string' or v=='' then
      push(ds,'DIA-002','Character argument '..i..' is not an emitted SQL fragment',node)
      return nil
    end
  end
  local op=r.name
  -- Optional dialect hook for operations that need regex/collation/word rules.
  if type(dialect.render_character_operation)=='function' then
    local sql,err=dialect:render_character_operation(r.operation,args,r)
    if sql then return sql end
    if err and err.code~='DIA-001' then render_error(ds,err,op,node);return nil end
  end
  local function cat(parts)
    if #parts == 1 then return parts[1] end
    return render_dialect(dialect,'concat',{parts,{operands_are_strings=true,
      null_policy='empty'}},ds,node)
  end
  if op=='UPCASE' then return 'UPPER('..args[1]..')' end
  if op=='LOWCASE' then return 'LOWER('..args[1]..')' end
  if op=='TRIM' then
    local x='RTRIM('..args[1]..')'
    return '(CASE WHEN '..x.." IS NULL OR "..x.." = '' THEN ' ' ELSE "..x..' END)'
  end
  if op=='STRIP' then return 'LTRIM(RTRIM('..args[1]..'))' end
  if op=='SUBSTR' or op=='SUBSTRN' then
    local start=r.argument_values[2].value
    local len=r.argument_values[3] and r.argument_values[3].value
    if len==nil then len=math.max(0,r.result_type.length-start+1) end
    return render_dialect(dialect,'substring',{args[1],tostring(start),tostring(len)},ds,node)
  end
  if op=='FIND' then
    if r.modifiers~='' then
      push(ds,'FUNC-CHAR-014','FIND modifiers need dialect render_character_operation',node)
      return nil
    end
    local haystack=args[1]
    local start=(r.argument_values[4] or {}).value
    if start then
      -- Position on a suffix is still 1-based; restore the original offset.
      local suffix=render_dialect(dialect,'substring',
        {haystack,tostring(start),tostring(math.max(0,(width_of(r.arg_types[1]) or 0)-start+1))},ds,node)
      if not suffix then return nil end
      haystack=suffix
    end
    local p=render_dialect(dialect,'position',{args[2],haystack},ds,node)
    if not p then return nil end
    if start then
      return '(CASE WHEN '..p..'=0 OR '..p..' IS NULL THEN 0 ELSE ('..p..' + '..(start-1)..') END)'
    end
    return '(CASE WHEN '..p..' IS NULL THEN 0 ELSE '..p..' END)'
  end
  if op=='COMPRESS' then
    if r.modifiers:gsub('o','')~='' or #args>2 and
       r.argument_values[2].value~=' ' then
      push(ds,'FUNC-CHAR-014','COMPRESS requires modifier/character-set dialect adapter',node)
      return nil
    end
    local characters=(r.argument_values[2] and r.argument_values[2].value) or ' '
    if characters~=' ' then
      push(ds,'FUNC-CHAR-014','COMPRESS character list requires dialect adapter',node)
      return nil
    end
    return "REPLACE("..args[1]..", ' ', '')"
  end
  if op=='TRANWRD' then
    local replacement=args[3]
    if r.argument_values[3].value=='' then replacement="' '" end
    return 'REPLACE('..args[1]..', '..args[2]..', '..replacement..')'
  end
  if op=='SCAN' then
    push(ds,'FUNC-CHAR-014','SCAN requires dialect render_character_operation',node)
    return nil
  end
  if op=='CAT' or op=='CATS' or op=='CATT' then
    local parts={}
    for i,v in ipairs(args) do
      if op=='CATS' then v='LTRIM(RTRIM('..v..'))'
      elseif op=='CATT' then v='RTRIM('..v..')' end
      parts[i]=v
    end
    return cat(parts)
  end
  if op=='CATX' then
    -- Build pieces linearly (not recursive accumulators, which expand SQL
    -- exponentially). Each item prefixes a delimiter iff an earlier item
    -- survived STRIP. Zero-length/missing items do not produce separators.
    local pieces,present={},{}
    for i=2,#args do
      local item='LTRIM(RTRIM('..args[i]..'))'
      local absent='('..item.." IS NULL OR "..item.." = '')"
      local piece
      if #present==0 then
        piece='(CASE WHEN '..absent.." THEN '' ELSE "..item..' END)'
      else
        local prefix=cat({args[1],item})
        if not prefix then return nil end
        piece='(CASE WHEN '..absent.." THEN '' WHEN ("..table.concat(present,' OR ')..
          ') THEN '..prefix..' ELSE '..item..' END)'
      end
      pieces[#pieces+1]=piece
      present[#present+1]='('..item.." IS NOT NULL AND "..item.." <> '')"
    end
    return cat(pieces)
  end
  push(ds,'FUNC-CHAR-001','No character emitter for '..op,node)
  return nil
end

--- Final SQL bridge for an already-lowered CharacterOperation.
--- sql_args must be emitted/escaped child SQL expressions, never raw SAS text.
--- This deliberately remains separate from C.lower's SQL-neutral IR output.
function C.render(ir,sql_args,ctx)
  ctx=ctx or {}
  local ds={}
  if type(ir)~='table' or ir.kind~='CharacterOperation' or
     type(ir.resolved_function)~='table' then
    push(ds,'FUNC-CHAR-016','Expected resolved CharacterOperation IR',ir)
    return nil,ds
  end
  if type(sql_args)~='table' or #sql_args~=#(ir.args or {}) then
    push(ds,'FUNC-CHAR-016','Emitter received a different number of SQL arguments',ir)
    return nil,ds
  end
  local sql=emit_sql(ir.resolved_function,sql_args,ctx,ir,ds)
  return sql,ds
end

--- Compatibility with expressions.lua's ctx.functions[NAME].emit contract.
--- In a full pipeline, call C.lower at IR lowering time and C.render at SQL time.
function C.emit(sql_args,node,ctx)
  ctx=ctx or {}
  local ir,ds=C.lower(node,ctx)
  if not ir then return nil,ds end
  local sql,render_ds=C.render(ir,sql_args,ctx)
  for _,d in ipairs(render_ds) do ds[#ds+1]=d end
  return sql,ds
end

for name,spec in pairs(SPECS) do
  local e={name=name,min_args=spec.min,max_args=spec.max,
    arguments=spec.args,variadic=spec.repeat_arg~=nil,
    result_length_rule=spec.len,result_kind=spec.len=='numeric' and 'numeric' or 'character',
    operation=spec.op,semantic_spec=spec}
  e.emit=function(sql_args,node,ctx)
    return C.emit(sql_args,node,ctx)
  end
  C.registry[name]=e
end

return C
