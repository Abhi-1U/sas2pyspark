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
  local pieces,base={},nil
  local numeric=expr.type.kind=='numeric'
  for _,part in ipairs(expr.macro_parts) do
    if type(part)=='string' then
      if part~='' then pieces[#pieces+1]=python.literal(part) end
    else
      local name='sas_'..part.name
      base=base or name
      local field=state.fields[name]
      if not field then
        field={name=name,text=part.text}
        state.fields[name]=field
        state.ordered[#state.ordered+1]=field
      end
      if numeric then field.numeric=true else field.as_text=true end
      pieces[#pieces+1]=(numeric and 'float(' or 'str(')..name..')'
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
    key=base
    if #pieces>1 or expr.macro_width then key=key..'_text' end
    local stem,i=key,1
    while state.parameters[key] do i=i+1;key=stem..'_'..i end
    state.parameters[key]={python=value,sql=dialect.render_literal(expr.value,expr.type)}
    state.by_expression[value]=key
  end
  return key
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

function M.describe(state)
  local args={}
  for _,field in ipairs(state.ordered) do
    local text=field.text or ''
    local typ,default='str',python.literal(text)
    if field.numeric then
      -- Keep noncanonical spellings when the same value also supplies SAS text.
      if text:match('^%d+$') and (text=='0' or text:sub(1,1)~='0') then
        typ,default='int',text
      elseif not field.as_text and tonumber(text) then
        typ,default='float',('%.17g'):format(tonumber(text))
        if text:match('^%d+%.%d+$') then default=text:gsub('^0+(%d)','%1') end
      end
    end
    if field.items then
      args[#args+1]={name=field.name,type='Sequence[str]',default=field.items,list=true}
    elseif state.fields[field.name] then
      args[#args+1]={name=field.name,type=typ,default=default}
    end
  end
  return args
end

return M
