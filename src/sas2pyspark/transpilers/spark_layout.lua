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

--- Lay out emitted Spark SQL by changing whitespace outside tokens only.
local lpeg=require('lpeg')
local P,R,S,C,Cp,Ct=lpeg.P,lpeg.R,lpeg.S,lpeg.C,lpeg.Cp,lpeg.Ct

local function quoted(delimiter, escape)
  local mark=P(delimiter)
  local doubled=mark*mark
  local escaped=escape and P('\\')*P(1) or P(false)
  return mark*(doubled+escaped+(1-mark))^0*mark
end

local space=S(' \t\r\n\f\v')
local word=(R('az','AZ','09')+S('_$'))^1
local comments=P('--')*(1-S('\r\n'))^0+P('/*')*(1-P('*/'))^0*P('*/')
local macro_parameter=P(':__sas_macro_')*R('09')^1*-word+P(':sas_')*word
local operators=P('<=>')+P('->')+P('<=')+P('>=')+P('<>')+P('!=')+P('||')
local token=comments+quoted("'",true)+quoted('"',true)+quoted('`',false)+macro_parameter+operators+word+(1-space)
local lex=Ct((Ct(C(space^0)*C(token)))^0)*Cp()
local clauses={FROM=true,WHERE=true,HAVING=true,LIMIT=true,OFFSET=true,
  UNION=true,EXCEPT=true,INTERSECT=true}
local join_types={INNER=true,LEFT=true,RIGHT=true,FULL=true,CROSS=true}
local MAX_LINE=100

local function direct_column(tokens,start)
  local i,length=start,0
  while tokens[i] do
    local raw=tokens[i][2]
    if not raw:match('^[%a_][%w_$]*$') and not raw:match('^`.*`$') then return end
    length=length+#raw
    local next_token=tokens[i+1] and tokens[i+1][2]:upper()
    if next_token~='.' then
      if not next_token or next_token==',' or next_token==')' or next_token==';' or clauses[next_token] then
        return length
      end
      return
    end
    length=length+1
    i=i+2
  end
end

local function multiline_cases(tokens)
  local stack,expanded,size={}, {},0
  for i,item in ipairs(tokens) do
    local raw=item[2]
    local key=raw:upper()
    size=size+#raw+(item[1]~='' and 1 or 0)
    if key=='CASE' then
      stack[#stack+1]={index=i,size=size,branches=0}
    else
      local open=stack[#stack]
      if open and key=='WHEN' then open.branches=open.branches+1
      elseif open and key=='END' then
        expanded[open.index]=size-open.size>72 or open.branches>1
        stack[#stack]=nil
      end
    end
  end
  return expanded
end

local M={}
-- SQL fallbacks have their own window layout. Inspect emitted clauses only,
-- ignoring quoted identifiers, literals and comments via the existing lexer.
function M.global_window(source)
  if not source:find('OVER',1,true) then return false end
  local tokens=lex:match(source)
  for i=1,#tokens-2 do
    if tokens[i][2]=='OVER' and tokens[i+1][2]=='(' and tokens[i+2][2]~='PARTITION' then return true end
  end
  return false
end

function M.replace_relation(source,identifier,replacement)
  local tokens,finish=lex:match(source)
  local parts={}
  for i,item in ipairs(tokens) do
    local previous=tokens[i-1] and tokens[i-1][2]:upper()
    local relation=previous=='FROM' or previous=='JOIN'
    parts[i]=item[1]..(relation and item[2]==identifier and replacement or item[2])
  end
  parts[#parts+1]=source:sub(finish)
  return table.concat(parts)
end

-- Bind only physical input relations to Spark SQL's DataFrame placeholders.
-- Leave literals, generated CTEs, subqueries and existing table aliases alone.
function M.frame_relations(source,inputs)
  local tokens,finish=lex:match(source)
  local out,bindings,used={},{},{}
  local function raw(i) return tokens[i] and tokens[i][2] or '' end
  local function escape(value) return (value:gsub('([{}])','%1%1')) end
  local i=1
  while i<=#tokens do
    local previous=raw(i-1):upper()
    local gap,value=tokens[i][1],raw(i)
    local last=i
    if previous=='FROM' or previous=='JOIN' then
      if raw(i+1)=='.' then last=i+2 end
      local relation=last==i and value or value..'.'..raw(last)
      local key=inputs[relation:lower()]
      if key then
        if not used[key] then
          used[key]=true
          bindings[#bindings+1]=key
        end
        local following=raw(last+1)
        value='{'..key..'}'
        if following:upper()~='AS' and following:sub(1,1)~='`' then
          value=value..' AS '..escape(raw(last))
        end
        i=last
      else value=escape(value) end
    else value=escape(value) end
    out[#out+1]=gap..value
    i=i+1
  end
  if #bindings==0 then return source,bindings end
  return table.concat(out)..source:sub(finish),bindings
end

function M.can_indent(sql)
  local tokens,finish=lex:match(sql)
  if sql:sub(finish):find('%S') or sql:find('[%z\1-\8\11-\31]') then return false end
  for _,item in ipairs(tokens) do
    local raw=item[2]
    if raw:find('[\r\n]') or raw=="'" or raw=='"' or raw=='`' then return false end
  end
  return true
end

-- Resolve compiler-created parameter tokens only outside quoted SQL and comments.
function M.parameter_defaults(source,bindings)
  local found,concrete=false,{}
  local tokens=lex:match(source)
  for _,item in ipairs(tokens) do
    local gap,raw=item[1],item[2]
    local key=raw:match('^:(sas_[%w_]+)$')
    local binding=key and bindings[key]
    if binding then
      found=true
      raw=binding.sql
    end
    concrete[#concrete+1]=gap..raw
  end
  return table.concat(concrete),found
end

function M.runtime_parts(source)
  if not source:find(':__sas_macro_',1,true) then return end
  local tokens,finish=lex:match(source)
  local parts,position,start={},1,1
  for _,item in ipairs(tokens) do
    local gap,raw=item[1],item[2]
    position=position+#gap
    local id=raw:match('^:__sas_macro_(%d+)$')
    if id then
      parts[#parts+1]=source:sub(start,position-1)
      parts[#parts+1]=tonumber(id)
      start=position+#raw
    end
    position=position+#raw
  end
  if #parts==0 or source:sub(finish):find('%S') then return end
  parts[#parts+1]=source:sub(start)
  return parts
end

function M.format(source,as_expression)
  local tokens,finish=lex:match(source)
  if source:sub(finish):find('%S') then return source end
  local result,frames,cases={},{{}},{}
  local expanded=multiline_cases(tokens)
  local width,line_indent,previous,after_break,join_columns=0,0,'',nil,false
  for i,item in ipairs(tokens) do
    local gap,raw=item[1],item[2]
    if raw=="'" or raw=='"' or raw=='`' then return source end
    local key=raw:upper()
    local following=tokens[i+1] and tokens[i+1][2]:upper()
    local frame=frames[#frames]
    local depth=#frames-1
    local indent=2*math.min(depth,6)
    local newline=after_break
    local packed=join_columns
    after_break=nil
    join_columns=false
    if key=='SELECT' then
      frame.query,frame.list=true,true
      local first=(following=='DISTINCT' or following=='ALL') and i+2 or i+1
      frame.direct=direct_column(tokens,first)
      if not as_expression and width>0 then newline=indent end
      if following~='DISTINCT' and following~='ALL' then after_break=indent+2 end
    elseif frame.list and previous=='SELECT' and (key=='DISTINCT' or key=='ALL') then
      after_break=indent+2
    elseif frame.query and (clauses[key] and not (key=='FROM' and previous=='DISTINCT') or
        (key=='GROUP' or key=='ORDER') and following=='BY' or
        join_types[key] and (following=='JOIN' or following=='OUTER') or
        key=='JOIN' and not (join_types[previous] or previous=='OUTER')) then
      frame.list=false
      frame.order_list=key=='ORDER' or key=='GROUP'
      newline=indent
    elseif frame.order_list and key=='BY' and tokens[i+1] and tokens[i+1][1]:find('[\r\n]') then
      after_break=indent+2
    elseif raw==',' and frame.order_list then
      after_break=indent+2
    elseif raw==',' and frame.list then
      local next_column=direct_column(tokens,i+1)
      if frame.direct and next_column and width+2+next_column<=MAX_LINE then
        join_columns=true
      else after_break=indent+2 end
      frame.direct=next_column
    elseif raw==')' and depth>0 and frame.query then
      newline=indent-2
    elseif key=='WITH' and not as_expression then
      -- WITH emitted for a CTE is followed by its identifier.
      if gap:find('[\r\n]') or previous=='(' then newline=indent end
    end
    local case=cases[#cases]
    if case and (key=='WHEN' or key=='ELSE') and case.expanded then
      newline=case.indent+2
    elseif case and key=='END' then
      if case.expanded then newline=case.indent end
      cases[#cases]=nil
    elseif raw=='->' then
      after_break=indent+2
    end
    local whitespace=gap~='' and ' ' or ''
    local keep_together=previous=='AS' or previous=='NULLS' or (previous=='IS' and (key=='NULL' or key=='NOT')) or
      ((previous=='DATE' or previous=='TIMESTAMP') and raw:sub(1,1)=="'")
    if i==1 then
      whitespace=''
    elseif previous:sub(1,2)=='--' then
      -- A line comment must end before the next token.
      whitespace='\n'..string.rep(' ',indent)
    elseif packed then
      whitespace=' '
    elseif newline~=nil or not keep_together and width+#whitespace+#raw>MAX_LINE and (gap~='' or previous==',') then
      whitespace='\n'..string.rep(' ',math.max(0,newline or indent+2))
    elseif gap:find('[\r\n]') then
      whitespace='\n'..string.rep(' ',indent)
    end
    result[#result+1]=whitespace..raw
    local indentation=whitespace:match('\n( *)$')
    if indentation then line_indent=#indentation end
    if key=='CASE' then
      local level=case and case.indent+2 or indent
      cases[#cases+1]={indent=math.max(indent,level,line_indent),expanded=expanded[i]}
    end
    local last=result[#result]:match('.*[\r\n](.*)$')
    width=last and #last or width+#whitespace+#raw
    if raw=='(' then frames[#frames+1]={}
    elseif raw==')' and depth>0 then frames[#frames]=nil end
    previous=key
  end
  local formatted=table.concat(result)
  local output=lex:match(formatted)
  if #output~=#tokens then return source end
  for i,item in ipairs(output) do
    if item[2]~=tokens[i][2] then return source end
  end
  return formatted
end

return M
