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

--- Lower the Spark-compatible subset of typed SAS expressions to Column builders.
local python=require('sas2pyspark.transpilers.python')
local macro_parameters=require('sas2pyspark.transpilers.macro_parameters')
local digests=require('sas2pyspark.dialects.spark_character').digests
local is_text=require('sas2pyspark.dialects.spark_output').is_text
local formats=require('sas2pyspark.dialects.format_registry')
local calendar=require('sas2pyspark.transpilers.native_temporal')
local M={}

local column_helpers={
  ROUND='round', INT='int', ABS='abs', SIGN='sign', SQRT='sqrt', EXP='exp',
  LOG='log', LOG2='log2', LOG10='log10', LOG1PX='log1px',
  SUM='sum', MEAN='mean', MIN='min', MAX='max', COALESCE='coalesce',
  CHOOSEN='choosen', ORDINAL='ordinal', WHICHN='whichn', WHICHC='whichc', CSS='css', CV='cv', USS='uss', GEOMEAN='geomean', HARMEAN='harmean', PCTL='pctl', IQR='iqr',
  STD='std', VAR='var', MEDIAN='median', LARGEST='largest', SMALLEST='smallest', CMISS='cmiss',
  N='n', NMISS='nmiss', RANGE='range',
}
for id in pairs(require('sas2pyspark.dialects.spark_native')) do
  if not id:match('^SAS_') then column_helpers[id]=id:lower() end
end
local aggregates={MIN='min',MAX='max',SUM='sum',AVG='avg',COUNT='count',NMISS='count',
  STDDEV_SAMP='stddev_samp',VAR_SAMP='var_samp',MEDIAN='median'}
local comparison={['=']=true,['<>']=true,['^=']=true,['~=']=true,['!=']=true,
  ['<']=true,['<=']=true,['>']=true,['>=']=true}
local literal=python.literal

local function numeric_literal(value,typ)
  if typ and typ.semantic_kind=='reference_id' then return tostring(math.tointeger(value)) end
  local number=('%.17g'):format(value)
  -- Preserve the exact DOUBLE. Avoid spelling e.g. 1.15 with seventeen
  -- digits when a shorter decimal parses to the very same IEEE value.
  if #number>15 and number:find('%.') then
    local bits=string.pack('d',value)
    for precision=1,16 do
      local shorter=('%.'..precision..'g'):format(value)
      if #shorter<#number and string.pack('d',tonumber(shorter))==bits then
        number=shorter
        break
      end
    end
  end
  return number:find('[.eE]') and number or number..'.0'
end

local function text_key(value)
  return 'F.rtrim(F.coalesce('..value..', F.lit("")))'
end

local function compare(op,left,right,character)
  if character then left,right=text_key(left),text_key(right) end
  if op=='=' then return left..'.eqNullSafe('..right..')' end
  if op=='<>' or op=='^=' or op=='~=' or op=='!=' then return '(~'..left..'.eqNullSafe('..right..'))' end
  if op=='>' or op=='>=' then
    left,right=right,left
    op=op=='>' and '<' or '<='
  end
  local ordinary='('..left..' '..op..' '..right..')'
  if character then return ordinary end
  local missing=left..'.isNull()'
  if op=='<' then missing='('..missing..' & '..right..'.isNotNull())' end
  return 'F.coalesce('..ordinary..', '..missing..')'
end

local emit
local function predicate(node,ctx,resolve)
  if ctx.predicates and node.kind=='variable' and ctx.predicates[node.version_id] then
    return ctx.predicates[node.version_id]
  end
  if ctx.options.native_columns and node.kind=='conditional' and
      node.if_true.kind=='literal' and node.if_true.value==1 and not node.if_true.macro_parts and
      node.if_false.kind=='literal' and node.if_false.value==0 and not node.if_false.macro_parts then
    return predicate(node.test,ctx,resolve)
  end
  local value=emit(node,ctx,resolve)
  if not value then return end
  if node.type and node.type.kind=='boolean' then return value end
  if node.type and node.type.kind=='numeric' then
    return '(F.coalesce('..value..', F.lit(0.0)) != 0)'
  end
end

local function args_of(nodes,ctx,resolve,render)
  local args={}
  render=render or emit
  for i,node in ipairs(nodes) do
    args[i]=render(node,ctx,resolve)
    if not args[i] then return end
  end
  return args
end

local function parameter_value(ctx,node)
  local key=macro_parameters.register(ctx.macro_parameters,node,ctx.dialect)
  if ctx.parameter_names then ctx.parameter_names[key]=true;return key end
  if ctx.builder then ctx.builder.arguments.sql_parameters=true end
  return 'sql_parameters['..literal(key)..']'
end

-- Scalar kernels share the signatures already checked by semantic analysis.
-- Keep literal options on the driver so helpers can build Catalyst expressions.
local runtime=require('sas2pyspark.dialects.spark_runtime')
local temporal=require('sas2pyspark.dialects.spark_temporal').functions
local capabilities=require('sas2pyspark.transpilers.column_capabilities')
local function runtime_call(node,ctx,resolve)
  local id=node.function_id
  local spec=runtime.specs[id]
  if id=='SAS_NORMAL' then return 'F.randn()' end
  if id=='SAS_UNIFORM' then return 'F.rand()' end
  if id=='SAS_UUID_BINARY' then return 'SAS.uuidgen(binary_result=1)' end
  if id=='UUIDGEN' then return 'SAS.uuidgen()' end
  local interval=id=='INTNX' or id=='INTCK' or id=='SAS_INTNX_DYNAMIC' or id=='SAS_INTCK_DYNAMIC'
  if not (spec or temporal[id] or id=='INDEX') then return end
  local args=args_of(node.args,ctx,resolve)
  if not args then return end
  local function option(i)
    local arg=node.args[i]
    if arg and arg.kind=='literal' and type(arg.value)=='string' then
      if arg.macro_parts and ctx.macro_parameters then args[i]=parameter_value(ctx,arg)
      else args[i]=literal(arg.value,true) end
    end
  end
  local name=spec and spec.kernel or id:lower()
  -- These K variants share the runtime's Unicode implementations.
  if id=='KUPCASE' or id=='KLOWCASE' or id=='KTRIM' or id=='KTRIMN' or id=='KLEFT' or id=='KRIGHT' or
      id=='KSTRIP' or id=='KTRANWRD' or id=='KCOUNTW' then name=name:sub(2) end
  local signature=node.resolved_signature
  if id:match('^ANY') or id:match('^NOT') then
    table.insert(args,2,literal(name))
    return python.call('SAS.class_position',args)
  elseif interval then
    name=id:find('INTNX',1,true) and 'intnx' or 'intck'
    option(1)
    option(4)
  elseif id=='SCAN' or id=='KSCAN' or id=='COUNTW' or id=='KCOUNTW' or id=='COMPRESS' or id=='KCOMPRESS' then
    local start=(id=='SCAN' or id=='KSCAN') and 3 or 2
    option(start)
    option(start+1)
  elseif id=='PROPCASE' or id=='KPROPCASE' or id=='TRANSLATE' or id=='KTRANSLATE'
      or id=='INDEXC' or id=='VERIFY' or id=='FINDC' or id=='COUNT' or id=='COUNTC'
      or id=='INDEXW' or id=='FINDW' or id=='WEEK' then
    for i=2,#args do
      option(i)
      local arg=node.args[i]
      if id=='FINDC' and i>=3 and arg.kind~='literal' and (arg.type or arg.value_type).kind=='character' then
        name='scalar_findc'
      end
    end
  elseif id=='DATDIF' or id=='YRDIF' then
    option(3)
  elseif id=='HOLIDAY' then
    option(1)
  elseif id=='FIND' then
    option(3)
    option(4)
  elseif id=='PRXPARSE' then
    local patterns=ctx.dialect.runtime_patterns
    local index=patterns and patterns.index[node.args[1].value]
    if not index then return end
    option(1)
    table.insert(args,1,'F.lit('..index..')')
  elseif id=='PRXMATCH' or id=='PRXCHANGE' then
    if node.args[1].type.kind=='numeric' then
      name=name..'_handle'
    else
      option(1)
      local times=id=='PRXCHANGE' and require('sas2pyspark.functions.numeric').constant_numeric(node.args[2])
      if (times==-1 or times==0 or times==1)
          and not node.args[2].macro_parts and not (node.args[2].operand and node.args[2].operand.macro_parts) then
        args[2]=tostring(math.tointeger(times))
      end
    end
  elseif id=='RAND' then
    option(1)
  elseif id=='DIVIDE' or id=='FUZZ' or id=='COMPFUZZ' or id=='NPV' or id=='COMPOUND' then
    name='native_'..name
  elseif (id=='MORT' or id=='SAVING') and node.args[3].kind=='literal' and not node.args[3].macro_parts then
    name='native_annuity'
    if id=='SAVING' then args[#args+1]='saving=True' end
  elseif id=='CONSTANT' then
    local constants={}
    for i,arg in ipairs(node.args) do
      if arg.kind~='literal' or arg.macro_parts then break end
      constants[i]=type(arg.value)=='number' and numeric_literal(arg.value) or literal(arg.value,true)
    end
    if #constants==#args then return python.call('SAS.literal_constant',constants) end
  elseif (id=='YYQ' or id=='JULDATE' or id=='DATEJUL') and ctx.options.yearcutoff then
    args[#args+1]=tostring(ctx.options.yearcutoff)
  elseif id=='PUTN' and ctx.options.locale then
    args[#args+1]='locale='..literal(ctx.options.locale)
  elseif id=='INPUTN' then
    args[#args+1]='datestyle='..literal(ctx.options.datestyle or 'MDY')
    args[#args+1]='yearcutoff='..(ctx.options.yearcutoff or 1926)
  elseif spec and spec.metadata and signature and signature.length then
    args[#args+1]=tostring(signature.length)
  end
  if ctx.udf_candidates and capabilities.requires_python(node,name) then
    ctx.udf_candidates[name]=interval and name:upper() or id:gsub('^SAS_','')
  end
  -- Numeric PRX handles refer to this job's registered pattern table.
  if id:match('^SAS_PRX') or name:match('_handle$') then
    table.insert(args,1,literal('sasrt_'..name))
    return python.call('F.call_udf',args)
  end
  local value=python.call('SAS.'..name,args)
  if id=='SCAN' and signature and signature.character_native then
    return python.call('F.substring',{value,'1','200'})
  end
  if id=='DAY' or id=='WEEKDAY' then return value..'.cast("double")' end
  return value
end

local function text_literal(node)
  if node.kind=='literal' and not node.macro_parts and type(node.value)=='string' then
    return literal(node.value:gsub(' +$',''),true)
  end
end

-- SAS character missing equals blank, and trailing blanks do not affect IN.
-- Keep these rules on both sides of isin, including runtime parameters.
local function membership(node,ctx,resolve)
  local value=emit(node.value,ctx,resolve)
  if not value then return end
  local character=node.value.type.kind=='character'
  if character then value='SAS.trimn('..value..')' end
  local items,has_missing={},false
  for i,item in ipairs(node.values) do
    if character then
      items[i]=text_literal(item)
      if not items[i] then
        local other=emit(item,ctx,resolve)
        if not other then return end
        items[i]='SAS.trimn('..other..')'
      end
    elseif item.kind=='literal' and not item.macro_parts and type(item.value)=='number' then
      items[#items+1]=numeric_literal(item.value,item.type)
    elseif item.kind=='unary' and (item.operator=='-' or item.operator=='+')
        and item.operand.kind=='literal' and not item.operand.macro_parts and type(item.operand.value)=='number' then
      items[#items+1]=item.operator..numeric_literal(item.operand.value,item.operand.type)
    elseif item.kind=='missing' and item.null_represents_ordinary_missing then
      has_missing=true
    else
      return
    end
  end
  local receiver=character and value or '('..value..')'
  local test
  if #items==0 then
    if not has_missing then return end
    test=receiver..'.isNull()'
  else
    test=python.call(receiver..'.isin',items)
    if not character then test='F.coalesce('..test..', F.lit('..(has_missing and 'True' or 'False')..'))' end
  end
  return node.negated and '(~'..test..')' or test
end

local function raw(node,ctx,resolve)
  if not node then return end
  if ctx.grouped_value then
    local value=ctx.grouped_value(node)
    if value then return value end
  end
  local kind=node.kind
  if kind=='literal' then
    if node.macro_parts and ctx.macro_parameters then
      return 'F.lit('..parameter_value(ctx,node)..')'
    end
    if type(node.value)=='number' then return 'F.lit('..numeric_literal(node.value,node.type)..')' end
    if type(node.value)=='string' then return 'F.lit('..literal(node.value,true)..')' end
  elseif kind=='missing' and node.type then
    if ctx.options.native_columns and node.type.kind=='character' and node.type.length then
      if node.type.length>1 then return 'F.lit(" " * '..node.type.length..')' end
      return 'F.lit(" ")'
    end
    if node.type.semantic_kind=='reference_id' then return 'F.lit(None).cast("bigint")' end
    return node.type.kind=='numeric' and 'F.lit(None).cast("double")' or nil
  elseif kind=='variable' or kind=='identifier' or kind=='calculated' then
    return resolve(node)
  elseif kind=='cast' and node.type and node.type.kind=='numeric' then
    local value=emit(node.operand,ctx,resolve)
    local target=node.type.semantic_kind=='reference_id' and 'bigint' or 'double'
    if value then return '('..value..').cast("'..target..'")' end
  elseif kind=='case' then
    local lines={}
    local function branch_value(value)
      -- PySpark when/otherwise accept scalar literals. Keep SAS padding
      -- visible as a width instead of embedding long runs of blanks.
      if ctx.options.spark_fidelity=='idiomatic' and value.kind=='literal' and not value.macro_parts then
        if type(value.value)=='number' then return numeric_literal(value.value) end
        if type(value.value)=='string' then
          if value.value:match('  +$') and not value.value:find('[\128-\255]') then
            return text_literal(value)..'.ljust('..#value.value..')'
          end
          return literal(value.value,true)
        end
      end
      return emit(value,ctx,resolve)
    end
    -- A CASE in the ELSE position continues the same first-match chain.
    -- CASE inside a THEN value remains scoped to that arm.
    local current=node
    while current and current.kind=='case' do
      for _,branch in ipairs(current.branches) do
        local test=predicate(branch.when,ctx,resolve)
        local value=branch_value(branch.then_expr)
        if not test or not value then return end
        lines[#lines+1]=python.call(#lines==0 and 'F.when' or '.when',{test,value})
      end
      current=current.else_expr
    end
    if current then
      local other=branch_value(current)
      if not other then return end
      lines[#lines+1]=python.call('.otherwise',{other})
    end
    if #lines>0 then
      return '(\n    '..table.concat(lines,'\n'):gsub('\n','\n    ')..'\n)'
    end
  elseif kind=='in_list' and ctx.options.spark_fidelity=='idiomatic' then
    return membership(node,ctx,resolve)
  elseif kind=='conditional' then
    if node.select_branch then
      -- Keep long SELECT groups within Python's expression nesting limit.
      -- The branch identifier is a single first-match CASE.
      local branches,current={},node
      while current.kind=='conditional' do
        branches[#branches+1]={when=current.test,then_expr=current.if_true}
        current=current.if_false
      end
      return emit({kind='case',branches=branches,else_expr=current,type=node.type},ctx,resolve)
    end
    local test=predicate(node.test,ctx,resolve)
    if test and ctx.data_step and node.type.kind=='character' then
      local yes,no=text_literal(node.if_true),text_literal(node.if_false)
      if yes and no and not (node.if_true.value..node.if_false.value):find('[\128-\255]') then
        -- Fit the chosen value once instead of emitting two padded literals.
        local choice=python.call('F.when',{test,yes},72)..'.otherwise('..no..')'
        if not node.if_true.value:match(' $') and not node.if_false.value:match(' $') then return choice end
        return python.call('SAS.char_pad',{choice,tostring(node.type.length)})
      end
    end
    local yes,no=emit(node.if_true,ctx,resolve),emit(node.if_false,ctx,resolve)
    if test and yes and no then return python.call('F.when',{test,yes})..'.otherwise('..no..')' end
  elseif kind=='like' then
    local value,pattern=emit(node.value,ctx,resolve),emit(node.pattern,ctx,resolve)
    if not value or not pattern then return end
    if node.escape_backslashes then
      pattern=python.call('F.replace',{text_key(pattern),
        'F.lit('..literal('\\')..')','F.lit('..literal('\\\\')..')'})
    end
    local args={text_key(value),pattern}
    if node.escape then args[3]='F.lit('..literal(node.escape)..')' end
    local test=python.call('F.like',args)
    return node.negated and '(~'..test..')' or test
  elseif kind=='between' and ctx.options.spark_fidelity=='idiomatic' then
    local value=emit(node.value,ctx,resolve)
    local low,high=emit(node.low,ctx,resolve),emit(node.high,ctx,resolve)
    if not value or not low or not high then return end
    if node.integer_range then
      return 'F.coalesce(('..value..').between('..low..', '..high..'), F.lit(False))'
    end
    local char=node.operand_type=='character'
    -- SAS accepts either endpoint order, including bounds supplied per row.
    local function within(a,b)
      return '('..compare('>=',value,a,char)..' & '..compare('<=',value,b,char)..')'
    end
    local test='('..within(low,high)..' | '..within(high,low)..')'
    return node.negated and '(~'..test..')' or test
  elseif kind=='binary' then
    local op=node.operator:lower()
    if op=='and' or op=='or' then
      local left,right=predicate(node.left,ctx,resolve),predicate(node.right,ctx,resolve)
      if left and right then
        -- MISSING(x) OR x='' can lower to two identical checks on one column.
        if left==right and node.right.kind=='binary' and node.right.operator=='='
            and node.right.left.kind=='variable' and
            (node.right.right.kind=='missing' or node.right.right.kind=='literal') then return left end
        local join=op=='and' and '&' or '|'
        if ctx.data_step and #left+#right>80 then
          return '(\n    '..left..'\n    '..join..' '..right..'\n)'
        end
        return '('..left..' '..join..' '..right..')'
      end
      return
    end
    local left,right=emit(node.left,ctx,resolve),emit(node.right,ctx,resolve)
    if not left or not right then return end
    if comparison[op] then
      local lhs=node.left.type and node.left.type.kind
      local rhs=node.right.type and node.right.type.kind
      if lhs~=rhs or lhs~='numeric' and lhs~='character' then return end
      if node.character_mode=='prefix' then
        -- A literal that fits the stored width and ends in a nonblank
        -- cannot match any bytes introduced by blank padding.
        local field,prefix=node.left,node.right
        if ctx.options.spark_fidelity=='idiomatic' and (op=='=' or op=='^=')
            and field.function_id=='SAS_CHAR_PAD' and prefix.kind=='literal' and not prefix.macro_parts
            and prefix.value:match('[^ ]$') and #prefix.value<=field.type.length then
          local column=emit(field.args[1],ctx,resolve)
          if not column then return end
          local test='F.coalesce(('..column..').startswith('..literal(prefix.value,true)..'), F.lit(False))'
          return op=='=' and test or '(~'..test..')'
        end
        return python.call('SAS.prefix_compare',{left,right,literal(op)})
      end
      if ctx.options.native_columns and lhs=='character' then
        local ne=op=='<>' or op=='^=' or op=='~=' or op=='!='
        if ctx.options.spark_fidelity=='idiomatic' and (op=='=' or ne) then
          local equal=python.call('SAS.text_eq',{text_literal(node.left) or left,text_literal(node.right) or right})
          return ne and '(~'..equal..')' or equal
        end
        if op=='=' then return python.call('SAS.text_eq',{left,right}) end
      end
      if ctx.options.native_columns and lhs=='numeric' then
        if op=='=' and node.left.kind=='identifier' and node.right.kind=='identifier' then
          return left..'.eqNullSafe('..right..')'
        end
        if node.right.kind=='missing' and op=='=' then return left..'.isNull()' end
        local function known(n)
          return n.kind=='literal' or (ctx.nonnull and ctx.nonnull[n.version_id])
        end
        if known(node.left) and known(node.right) then
          local symbol=({['=']='==',['<>']='!=',['^=']='!=',['~=']='!='})[op] or op
          return '('..left..' '..symbol..' '..right..')'
        end
        if known(node.right) and (op=='>' or op=='>=' or op=='<' or op=='<=') then
          local missing=op:sub(1,1)=='<' and 'True' or 'False'
          return 'F.coalesce('..left..' '..op..' '..right..', F.lit('..missing..'))'
        end
      end
      return compare(op,'('..left..')','('..right..')',lhs=='character')
    end
    if node.type and node.type.kind=='numeric' then
      -- Guard intermediate results too: a later comparison may observe missingness.
      if op=='**' then return 'SAS.finite(F.pow('..left..', '..right..'))' end
      if op=='/' then return 'SAS.finite(F.try_divide('..left..', '..right..'))' end
      if op=='+' or op=='-' or op=='*' then
        return 'SAS.finite('..left..' '..op..' '..right..')'
      end
    end
  elseif kind=='unary' then
    if node.operator:lower()=='not' then
      if ctx.data_step and node.operand.operator=='^=' and node.operand.operand_type=='character' then
        local equal={kind='binary',operator='=',left=node.operand.left,right=node.operand.right,
          character_mode=node.operand.character_mode}
        return emit(equal,ctx,resolve)
      end
      local value=predicate(node.operand,ctx,resolve)
      if value then return '(~'..value..')' end
    else
      local value=emit(node.operand,ctx,resolve)
      if value then return node.operator=='-' and '(-'..value..')' or value end
    end
  elseif kind=='call' then
    local id=node.function_id
    local spec=node.resolved_signature
    if id=='SAS_SELECT_UNMATCHED' then
      return 'F.raise_error(F.lit("SAS SELECT has no matching WHEN and no OTHERWISE")).cast("double")'
    end
    if ctx.options.native_columns and (id=='SAS_ARRAY_INDEX' or id=='SAS_ARRAY_GET') then
      local args=args_of(node.args,ctx,resolve)
      if not args then return end
      if id=='SAS_ARRAY_INDEX' then
        return python.call('SAS.array_index',{args[1],tostring(spec.lower),tostring(spec.upper)})
      end
      local items={}
      for i=2,#args do
        items[#items+1]=node.type.kind=='numeric' and '('..args[i]..').cast("double")' or args[i]
      end
      return python.call('F.element_at',{python.call('F.array',items),'('..args[1]..').cast("int")'})
    elseif ctx.options.spark_fidelity=='idiomatic' and (id=='SAS_SORTC' or id=='SAS_VARYING') then
      local args=args_of(node.args,ctx,resolve)
      if not args then return end
      local constant=tostring(node.args[#args].value)
      if id=='SAS_VARYING' then return python.call('SAS.varying',{args[1],args[2],constant}) end
      table.remove(args)
      for i,value in ipairs(args) do args[i]='F.rtrim(F.coalesce('..value..', F.lit("")))' end
      return python.call('F.get',{'F.sort_array('..python.call('F.array',args)..')',constant})
    elseif id=='SAS_CONCAT' then
      local args=args_of(node.args,ctx,resolve)
      if not args then return end
      for i,value in ipairs(args) do
        local arg=node.args[i]
        local formatted=arg.function_id=='PUT' and arg.resolved_signature.family=='BEST'
        if not formatted and arg.kind~='literal' and arg.function_id~='SAS_CHAR_PAD' and arg.function_id~='SAS_CONCAT' then
          args[i]='F.coalesce('..value..', F.lit(""))'
        end
      end
      return python.call('F.concat',args)
    elseif id=='SAS_PUT_LIST' then
      local args=args_of(node.args,ctx,resolve)
      if not args then return end
      for i,arg in ipairs(args) do
        args[i]=node.args[i].type.kind=='numeric' and 'F.trim(SAS.put('..arg..', "BEST12."))'
          or 'F.trim(F.coalesce('..arg..', F.lit("")))'
      end
      table.insert(args,1,'" "')
      return python.call('F.concat_ws',args)
    elseif ctx.options.spark_fidelity=='idiomatic' and spec and spec.family and
        (id=='INPUT' or id=='PUT' and spec.family~='HEX' and spec.family~='$HEX') then
      local dates=formats[spec.family] and formats[spec.family].dates
      if ctx.native_temporal and id=='PUT' and dates and dates[spec.width] and calendar.kind(node.args[1])=='date' then
        local day=M.emit(node.args[1],ctx,resolve)
        if day then return python.call('SAS.put_native_date',{day,literal(dates[spec.width]),tostring(spec.width)}) end
      end
      local value=emit(node.args[1],ctx,resolve)
      if not value then return end
      if ctx.options.standalone and id=='PUT' and dates and dates[spec.width] then
        return python.call('SAS.put_date',{value,literal(dates[spec.width]),tostring(spec.width)})
      end
      local fmt=spec.family..spec.width..'.'..(spec.decimals>0 and spec.decimals or '')
      local args={value,literal(fmt)}
      if spec.datestyle and spec.datestyle~='MDY' then args[#args+1]='datestyle='..literal(spec.datestyle) end
      if spec.yearcutoff and spec.yearcutoff~=1926 then args[#args+1]='yearcutoff='..spec.yearcutoff end
      if spec.locale and spec.locale~='en_US' then args[#args+1]='locale='..literal(spec.locale) end
      return python.call('SAS.'..id:lower(),args)
    elseif spec and spec.custom and spec.format_name then
      local value=emit(node.args[1],ctx,resolve)
      if not value then return end
      local custom=spec.custom
      local input=custom.input_type=='character' and text_key(value) or '('..value..')'
      local function entry(item)
        if item.missing then return 'F.lit(None).cast("double")' end
        local raw=type(item.value)=='number' and numeric_literal(item.value) or literal(item.value,true)
        return 'F.lit('..raw..')'
      end
      local rules,conditions={},{}
      local simple=id=='PUT' and custom.input_type=='numeric'
      for _,rule in ipairs(spec.custom.rules) do
        local lo,hi=rule.low,rule.high
        local key=lo.missing and 'None' or tostring(lo.value)
        local test
        if hi then
          if lo.bound or hi.bound or lo.open or hi.open then simple=false end
          key='('..key..', '..tostring(hi.value)..')'
          local lower=lo.bound and input..'.isNotNull()' or
            '('..input..(lo.open and ' > ' or ' >= ')..entry(lo)..')'
          local upper=hi.bound and input..'.isNotNull()' or
            '('..input..(hi.open and ' < ' or ' <= ')..entry(hi)..')'
          test=lower..' & '..upper
        else
          test=input..'.eqNullSafe('..entry(lo)..')'
        end
        conditions[#conditions+1]='when('..test..', '..entry(rule.label)..')'
        if simple then rules[#rules+1]=key..': '..literal(rule.label.value,true) end
      end
      if simple then
        if custom.other then rules[#rules+1]='...: '..literal(custom.other.value,true) end
        return python.call('SAS.put',{value,literal(spec.format_name),'rules={'..table.concat(rules,', ')..'}'})
      end
      local fallback=custom.other and entry(custom.other) or
        custom.result_type=='numeric' and 'F.lit(None).cast("double")' or
        'F.coalesce('..input..'.cast("string"), F.lit("."))'
      if #conditions==0 then return fallback end
      return 'F.'..table.concat(conditions,'.')..'.otherwise('..fallback..')'
    elseif id=='SAS_RESIZE' and spec and spec.binary then
      local value=emit(node.args[1],ctx,resolve)
      if value then return python.call('SAS.fixed_bytes',{value,tostring(spec.length)}) end
    elseif digests[id] or id=='PUT' and spec and (spec.family=='HEX' or spec.family=='$HEX') then
      local input=node.args[1]
      local value=emit(input,ctx,resolve)
      if not value then return end
      if spec.byte_width then
        value=python.call('SAS.fixed_bytes',{value,tostring(spec.byte_width)})
      end
      if digests[id] then return python.call('SAS.'..id:lower(),{value}) end
      return python.call('SAS.put',{value,literal(spec.family..spec.width..'.')})
    elseif ctx.options.native_columns and (id=='CATX' or id=='CATS' or id=='CATT' or id=='CAT'
        or id=='SAS_CHAR_FIT' or id=='SAS_CHAR_PAD') then
      local args=args_of(node.args,ctx,resolve)
      if args and id=='SAS_CHAR_PAD' and ctx.data_step then
        -- Numeric formats below produce non-null ASCII text. RPAD fits
        -- their width without repeating the conversion in UTF-8 checks.
        local input,width=node.args[1],node.args[2]
        local family=input.resolved_signature and input.resolved_signature.family
        if input.function_id=='PUT' and family and width.kind=='literal' and
            (family=='' or family=='Z' or family=='COMMA' or family=='COMMAX' or
             family=='DOLLAR' or family=='PERCENT') then
          return python.call('F.rpad',{args[1],tostring(width.value),literal(' ')})
        end
      end
      if args and id:match('^CAT') then
        local character_only=true
        for _,arg in ipairs(node.args) do
          if (arg.type or arg.value_type).kind~='character' then character_only=false end
        end
        if character_only then args[#args+1]='character_only=True' end
      end
      if args then return python.call('SAS.'..id:lower():gsub('^sas_',''),args) end
    elseif ctx.options.native_columns and id=='SAS_RUNTIME_NUMBER' and node.args[1].kind=='literal' then
      local typ=(node.type or node.value_type).kind=='character' and 'string' or 'double'
      return 'F.lit(macro_numbers['..node.args[1].value..']).cast("'..typ..'")'
    elseif ctx.options.native_columns and id=='SAS_RUNTIME_IN' then
      local value=emit(node.args[1],ctx,resolve)
      if not value then return end
      local text=(node.args[1].type or node.args[1].value_type).kind=='character'
      if text then value=text_key(value) end
      local values='macro_numbers['..node.args[2].value..']'
      return 'F.exists(F.lit('..values..').cast("array<'..(text and 'string' or 'double')..'>"), lambda v: v.eqNullSafe('..value..'))'
    elseif id=='MDY' then
      local first=node.args[1].macro_parts
      if first and first[1].component=='month' and not ctx.parameter_names then
        local name='sas_'..first[1].name
        macro_parameters.register(ctx.macro_parameters,node.args[1],ctx.dialect)
        if ctx.builder then ctx.builder.arguments[name]=true end
        return python.call('SAS.mdy',{name..'.month',name..'.day',name..'.year'})
      end
      local args=args_of(node.args,ctx,resolve)
      if args and ctx.options.yearcutoff then args[#args+1]='yearcutoff='..ctx.options.yearcutoff end
      if args then return python.call('SAS.mdy',args) end
    elseif id=='YEAR' then
      local args=args_of(node.args,ctx,resolve)
      if args then return python.call('SAS.year',args) end
    elseif ctx.options.spark_fidelity=='idiomatic' and (id=='INTNX' or id=='INTCK' or id=='UUIDGEN') then
      return runtime_call(node,ctx,resolve)
    elseif id=='INTNX' then
      local interval,date,step,alignment=table.unpack(node.args)
      if interval.kind~='literal' or interval.macro_parts or interval.value:lower()~='month' or
          not alignment or alignment.kind~='literal' or alignment.macro_parts or alignment.value:lower()~='same' then return end
      local args=args_of({date,step},ctx,resolve)
      if args then return python.call('SAS.intnx',{literal(interval.value),args[1],args[2],literal(alignment.value)}) end
    elseif (id=='COALESCEC' or (id=='COALESCE' and node.type.kind=='character' and
        ctx.options.spark_fidelity=='idiomatic')) and ctx.options.native_columns then
      local args=args_of(node.args,ctx,resolve)
      if not args then return end
      local result=python.call('SAS.coalescec',args)
      if spec and spec.sql_buffer then
        return python.call('F.substring',{result,'1',tostring(node.type.length)})
      end
      return result
    elseif column_helpers[id] then
      if id=='COALESCE' and node.type.kind~='numeric' then return end
      local args=args_of(node.args,ctx,resolve)
      if args and (id=='MOD' or id=='MODZ') and spec and spec.exact_integer then
        return python.call('SAS.mod_integer',args)
      end
      if args and id=='ROUND' and ctx.options.spark_rounding=='idiomatic' then
        local unit=node.args[2]
        if not unit then return python.call('F.round',{args[1]}) end
        if unit.kind=='literal' then
          if unit.macro_parts and ctx.macro_parameters then
            return python.call('SAS.round_native',{args[1],parameter_value(ctx,unit)})
          end
          for scale=-15,15 do
            if unit.value==tonumber('1e'..(-scale)) then
              return python.call('F.round',{args[1],tostring(scale)})
            end
          end
        end
      end
      if args and (id=='LENGTHC' or id=='LENGTHM') and spec and spec.length then
        args[2]='width='..spec.length
      end
      if args then return python.call('SAS.'..column_helpers[id],args) end
    elseif ctx.options.spark_fidelity=='idiomatic' then
      return runtime_call(node,ctx,resolve)
    end
  elseif kind=='aggregate' and aggregates[node.function_id] then
    local fn=aggregates[node.function_id]
    if ctx.options.spark_fidelity~='idiomatic' and
        (node.partition_by or node.distinct or node.sas_character_count or node.function_id=='NMISS' or
         fn=='stddev_samp' or fn=='var_samp' or fn=='median') then return end
    local direct=ctx.native_temporal and (fn=='min' or fn=='max' or fn=='count')
    local value=node.star and 'F.lit(1)' or (direct and M.emit or emit)(node.args[1],ctx,resolve)
    if not value then return end
    if node.sas_character_count then
      local trimmed='F.rtrim('..value..')'
      value='F.when('..trimmed..' != F.lit(""), '..trimmed..')'
    end
    if node.function_id=='NMISS' then value='F.when(('..value..').isNull(), 1)' end
    local over=''
    if node.partition_by then
      local keys=args_of(node.partition_by,ctx,resolve,M.emit)
      if not keys then return end
      if #keys==0 and ctx.window_usage then ctx.window_usage.single=true end
      for i,key in ipairs(node.partition_by) do
        if is_text(key.type) then keys[i]=text_key(keys[i]) end
      end
      over='.over('..python.call('Window.partitionBy',keys)..')'
    end
    if node.distinct and fn~='min' and fn~='max' then
      if fn=='count' and over=='' then fn='countDistinct'
      elseif fn=='count' then return 'F.size(F.collect_set('..value..')'..over..')'
      elseif fn=='sum' and over=='' then fn='sum_distinct'
      elseif fn=='avg' or fn=='sum' then
        local values='F.collect_set('..value..')'..over
        local sum='F.aggregate('..values..', F.lit(None).cast("double"), lambda s, x: F.coalesce(s, F.lit(0.0)) + x)'
        sum='SAS.finite('..sum..')'
        return fn=='avg' and 'F.try_divide('..sum..', F.size('..values..'))' or sum
      else
        local values='F.collect_set(('..value..').cast("double"))'..over
        if fn=='median' then return 'SAS.array_median('..values..')' end
        local variance='SAS.array_variance('..values..')'
        return fn=='var_samp' and variance or 'F.sqrt('..variance..')'
      end
    end
    local result=python.call('F.'..fn,{value})..over
    if fn=='sum' or fn=='sum_distinct' or fn=='avg' then
      -- Apply the check after the window, never to each row independently.
      if not ctx.options.native_columns and ctx.options.spark_profile~='minio-delta' then return end
      return 'SAS.finite('..result..')'
    end
    return result
  end
end

local function value(node,ctx,resolve)
  if not node or not ctx.native_temporal then return raw(node,ctx,resolve) end
  return calendar.emit(node,ctx,resolve,raw,value,predicate)
end

-- The legacy expression renderer expects numeric operands. Let the native
-- renderer handle an entire subtree before converting its result, if needed.
emit=function(node,ctx,resolve)
  if not ctx.native_temporal then return raw(node,ctx,resolve) end
  return calendar.convert(value(node,ctx,resolve),calendar.kind(node),nil)
end

function M.filter(node,ctx,resolve)
  if ctx.native_temporal and node.kind=='binary' and node.type.kind=='boolean' then
    return calendar.emit(node,ctx,resolve,raw,value,predicate,M.filter)
  end
  return predicate(node,ctx,resolve)
end

M.emit,M.predicate,M.text_key=value,predicate,text_key
return M
