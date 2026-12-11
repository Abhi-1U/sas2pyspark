--- Lower the Spark-compatible subset of typed SAS expressions to Column builders.
local python=require('sas2pyspark.transpilers.python')
local macro_parameters=require('sas2pyspark.transpilers.macro_parameters')
local M={}

local column_helpers={
  ROUND='round', INT='int', ABS='abs', SIGN='sign', SQRT='sqrt', EXP='exp',
  LOG='log', LOG2='log2', LOG10='log10', LOG1PX='log1px',
  SUM='sum', MEAN='mean', MIN='min', MAX='max', COALESCE='coalesce',
  N='n', NMISS='nmiss', RANGE='range',
}
local aggregates={MIN='min',MAX='max',SUM='sum',AVG='avg',COUNT='count'}
local comparison={['=']=true,['<>']=true,['^=']=true,['~=']=true,['!=']=true,
  ['<']=true,['<=']=true,['>']=true,['>=']=true}
local literal=python.literal

local function numeric_literal(value)
  local number=('%.17g'):format(value)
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
  local value=emit(node,ctx,resolve)
  if not value then return end
  if node.type and node.type.kind=='boolean' then return value end
  if node.type and node.type.kind=='numeric' then
    return '(F.coalesce('..value..', F.lit(0.0)) != 0)'
  end
end

local function args_of(nodes,ctx,resolve)
  local args={}
  for i,node in ipairs(nodes) do
    args[i]=emit(node,ctx,resolve)
    if not args[i] then return end
  end
  return args
end

emit=function(node,ctx,resolve)
  if not node then return end
  local kind=node.kind
  if kind=='literal' then
    if node.macro_parts and ctx.macro_parameters then
      local parameter=macro_parameters.register(ctx.macro_parameters,node,ctx.dialect)
      return 'F.lit(sql_parameters['..literal(parameter)..'])'
    end
    if type(node.value)=='number' then return 'F.lit('..numeric_literal(node.value)..')' end
    if type(node.value)=='string' then return 'F.lit('..literal(node.value,true)..')' end
  elseif kind=='missing' and node.type then
    return node.type.kind=='numeric' and 'F.lit(None).cast("double")' or nil
  elseif kind=='variable' or kind=='identifier' or kind=='calculated' then
    return resolve(node)
  elseif kind=='cast' and node.type and node.type.kind=='numeric' then
    local value=emit(node.operand,ctx,resolve)
    if value then return '('..value..').cast("double")' end
  elseif kind=='conditional' then
    local test=predicate(node.test,ctx,resolve)
    local yes,no=emit(node.if_true,ctx,resolve),emit(node.if_false,ctx,resolve)
    if test and yes and no then return python.call('F.when',{test,yes})..'.otherwise('..no..')' end
  elseif kind=='binary' then
    local op=node.operator:lower()
    if op=='and' or op=='or' then
      local left,right=predicate(node.left,ctx,resolve),predicate(node.right,ctx,resolve)
      if left and right then return '('..left..(op=='and' and ' & ' or ' | ')..right..')' end
      return
    end
    local left,right=emit(node.left,ctx,resolve),emit(node.right,ctx,resolve)
    if not left or not right then return end
    if comparison[op] then
      local lhs=node.left.type and node.left.type.kind
      local rhs=node.right.type and node.right.type.kind
      if lhs~=rhs or lhs~='numeric' and lhs~='character' then return end
      return compare(op,'('..left..')','('..right..')',lhs=='character')
    end
    if node.type and node.type.kind=='numeric' then
      if op=='/' then return 'SAS.finite(F.try_divide('..left..', '..right..'))' end
      if op=='+' or op=='-' or op=='*' then
        return 'SAS.finite('..left..' '..op..' '..right..')'
      end
    end
  elseif kind=='unary' then
    if node.operator:lower()=='not' then
      local value=predicate(node.operand,ctx,resolve)
      if value then return '(~'..value..')' end
    else
      local value=emit(node.operand,ctx,resolve)
      if value then return node.operator=='-' and '(-'..value..')' or value end
    end
  elseif kind=='call' then
    local id=node.function_id
    if id=='INTNX' then
      local interval,date,step,alignment=table.unpack(node.args)
      if interval.kind~='literal' or interval.macro_parts or interval.value:lower()~='month' or
          not alignment or alignment.kind~='literal' or alignment.macro_parts or alignment.value:lower()~='same' then return end
      local args=args_of({date,step},ctx,resolve)
      if args then return python.call('SAS.intnx',{literal(interval.value),args[1],args[2],literal(alignment.value)}) end
    elseif column_helpers[id] then
      if id=='COALESCE' and node.type.kind~='numeric' then return end
      local args=args_of(node.args,ctx,resolve)
      if args then return python.call('SAS.'..column_helpers[id],args) end
    end
  elseif kind=='aggregate' and aggregates[node.function_id] and not node.partition_by and
      not node.distinct and not node.sas_character_count then
    local args=node.star and {'F.lit(1)'} or args_of(node.args,ctx,resolve)
    if args then return python.call('F.'..aggregates[node.function_id],args) end
  end
end

M.emit,M.predicate=emit,predicate
return M
