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

--- Bind source-derived DATA-step scalar expressions to PySpark named SQL parameters.
local python=require('sas2pyspark.transpilers.python')
local M={}

function M.new()
  return {fields={},ordered={},parameters={},by_expression={}}
end

function M.register(state,expr,dialect)
  local pieces,base,component,after,captured={},nil,nil,nil,nil
  local numeric=expr.type.kind=='numeric'
  for _,part in ipairs(expr.macro_parts) do
    if type(part)=='string' then
      if part~='' then pieces[#pieces+1]=python.literal(part) end
    elseif part.runtime then
      captured=math.max(captured or 0,part.runtime)
      state.deferred_parameters=true
      state.runtime_text=true
      base=base or 'sas_capture_'..part.runtime
      pieces[#pieces+1]='macro_text['..part.runtime..']'
    elseif part.stub then
      after=math.max(after or 0,part.stub)
      base=base or 'sas_stub_'..part.stub
      pieces[#pieces+1]=(numeric and 'float(' or 'str(')..'stub_value_'..part.stub..')'
    else
      local name='sas_'..part.name
      base=base or name
      local field=state.fields[name]
      if not field then
        field={name=name,text=part.text,run_day=part.run_day}
        state.fields[name]=field
        state.ordered[#state.ordered+1]=field
      end
      if numeric then field.numeric=true else field.as_text=true end
      if expr.type.semantic_kind=='reference_id' then field.reference_id=true end
      if part.date_value then
        pieces[#pieces+1]=part.calendar and '('..name..' - date(1960, 1, 1)).days' or name
      elseif part.derived or part.calendar then
        -- A quoted %LET reference is SAS source text, not a numeric day.
        pieces[#pieces+1]=python.literal(part.text)
      elseif part.component then
        component=part.component
        pieces[#pieces+1]=name..'.'..component
      elseif part.mdy then
        -- Recreate the SAS text with its original case, spacing and padding.
        local i=0
        local template=part.text:gsub('%d+',function(digits)
          i=i+1
          return '{0.'..({'month','day','year'})[i]..':0'..#digits..'d}'
        end)
        pieces[#pieces+1]=python.literal(template)..'.format('..name..')'
      else
        pieces[#pieces+1]=(expr.type.semantic_kind=='reference_id' and 'int('
          or numeric and 'float(' or 'str(')..name..')'
      end
    end
  end
  local value=table.concat(pieces,' + ')
  if expr.macro_width then
    -- SAS character storage is byte-sized. Resize before binding the string.
    state.fixed_text=true
    value='fit_sas_text('..value..', '..expr.macro_width..')'
  end
  local key=state.by_expression[value]
  if not key then
    key=component and base..'_'..component or base
    if #pieces>1 or expr.macro_width then key=key..'_text' end
    local stem,i=key,1
    while state.parameters[key] do i=i+1;key=stem..'_'..i end
    state.parameters[key]={python=value,component=component,after_stub=after,after_capture=captured,
      sql=(after or captured) and ':'..key or dialect.render_literal(expr.value,expr.type)}
    state.by_expression[value]=key
  end
  return key
end

local function stub_argument(arg)
  if type(arg)=='string' then return python.literal(arg,true) end
  local pieces={}
  for _,part in ipairs(arg.parts) do
    pieces[#pieces+1]=type(part)=='string' and python.literal(part,true) or 'str(stub_value_'..part.stub..')'
  end
  return table.concat(pieces,' + ')
end

-- One editable function per macro, one invocation per expansion. Resolve
-- SQL parameters only after their last input has become available in run().
function M.stub_calls(bundle)
  local calls={}
  for id,call in ipairs(bundle.macro_stubs) do
    local name=call.name
    if not bundle.macro_helpers[name] then
      bundle.macro_helpers[name]=table.concat({
        '# WARNING MACRO-STUB '..call.label..' has no implementation.',
        'def '..name..'(spark, *args):',
        '    # TODO Implement '..call.label..' here. Arguments arrive as SAS text in source order.',
        '    raise NotImplementedError("Implement '..name..' for '..call.label..'")',
        '', '',
      },'\n')
    end
    local args={'spark'}
    for _,arg in ipairs(call.args) do args[#args+1]=stub_argument(arg) end
    local prefix=call.statement and '' or 'stub_value_'..id..' = '
    calls[id]={
      '# SAS line '..call.span.start_line..' '..call.source:gsub('[%c]+',' '),
      prefix..python.call(name,args),
    }
  end
  local state=bundle.macro_parameters
  local pending={}
  for key,binding in pairs(state.parameters) do
    if binding.after_stub then pending[#pending+1]=key end
  end
  table.sort(pending)
  for _,key in ipairs(pending) do
    local binding=state.parameters[key]
    local lines=calls[binding.after_stub]
    lines[#lines+1]='sql_parameters['..python.literal(key)..'] = '..binding.python
  end
  state.deferred_parameters=state.deferred_parameters or #pending>0
  return calls
end

-- PROC SQL passes typed expression trees directly to the expression emitter.
-- Copy changed paths so literal-specific optimizations see a runtime operand.
function M.expression(node,ctx)
  if node.kind=='literal' and node.macro_parts then
    return {kind='call',function_id='SAS_BOUND_VALUE',args={},type=node.type,
      semantics=node.semantics,span=node.span,
      parameter=M.register(ctx.macro_parameters,node,ctx.dialect)}
  end
  local copy
  for key,child in pairs(node) do
    if type(child)=='table' and key~='span' and key~='origin' then
      local replacement=M.expression(child,ctx)
      if replacement~=child then
        if not copy then
          copy={}
          for k,v in pairs(node) do copy[k]=v end
        end
        copy[key]=replacement
      end
    end
  end
  return copy or node
end

-- No expression provides type information yet. Recognize literal values
-- only, leaving zero-padded codes and arbitrary SAS expressions intact.
local function unused(item)
  local text=item.text
  local typ,default='str',python.literal(text)
  local number=tonumber(text)
  if number and math.abs(number)<math.huge and not text:find('[^%d.Ee+%-]') then
    if text:match('^[+-]?%d+$') then
      if not text:match('^[+-]?0%d+$') then typ,default='int',text end
    else
      -- Decimal and exponent forms are valid Python float literals too.
      typ,default='float',text
    end
  end
  return {name='sas_'..item.name,type=typ,default=default}
end

function M.describe(state)
  local args,derived={},{}
  for _,item in ipairs(state.lets and state.lets.values or {}) do
    if item.derived then derived['sas_'..item.name]=true end
  end
  for _,field in ipairs(state.ordered) do
    local text=field.text or ''
    local typ,default='str',python.literal(text)
    if field.numeric then
      -- Keep noncanonical spellings when the same value also supplies SAS text.
      if field.reference_id and not field.as_text and math.tointeger(text) then
        typ,default='int',tostring(math.tointeger(text))
      elseif text:match('^%d+$') and (text=='0' or text:sub(1,1)~='0') then
        typ,default='int',text
      elseif not field.as_text and tonumber(text) then
        typ,default='float',('%.17g'):format(tonumber(text))
        if text:match('^%d+%.%d+$') then default=text:gsub('^0+(%d)','%1') end
      end
    end
    if field.items then
      args[#args+1]={name=field.name,type='Sequence[str]',default=field.items,list=true}
    elseif state.fields[field.name] and not derived[field.name] then
      args[#args+1]={name=field.name,type=typ,default=default,run_day=field.run_day,reference_id=field.reference_id}
    end
  end
  if state.lets then
    local active={}
    for _,arg in ipairs(args) do active[arg.name]=arg end
    for _,item in ipairs(state.lets.values) do
      local name='sas_'..item.name
      local arg=active[name]
      if not arg and not item.derived and (item.date_source or not item.referenced and not item.structural) then
        arg=unused(item)
        args[#args+1]=arg
      end
      local date=item.mdy or item.sys_mdy or item.calendar
      if arg and date then
        local value=('date(%d, %d, %d)'):format(date.year,date.month,date.day)
        if item.sys_mdy then
          -- %SYSFUNC has already evaluated to a scalar, including in quoted text.
          arg.default='('..value..' - date(1960, 1, 1)).days'
          if arg.type=='str' then arg.default='str('..arg.default..')' end
        else
          arg.type,arg.default='date',value
        end
        arg.needs_date=true
      end
    end
  end
  return args
end

return M
