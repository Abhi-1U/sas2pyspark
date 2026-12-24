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

local nodes = require('sas2pyspark.ast.nodes')
local literals = require('sas2pyspark.lexer.literals')
local M = {}

local function integer(token)
  if not token or not token:match('^%d+$') then return end
  local value=tonumber(token)
  if value and value<=2147483647 then return value end
end

-- Each member becomes a binding and may also expand into Spark expressions.
M.max_members = 4096
-- Initializing new columns also builds assignment and optimizer state.
M.max_new_members = 512
M.max_character_bytes = 256 * 1024

-- Resolve OF lists at the call site, after SET and earlier assignments
-- have established the ordered PDV. Never mutate the parser's arguments.
function M.expand_of(arguments,scope,reject)
  local expanded
  for i,arg in ipairs(arguments) do
    if arg.tag=='OfList' then
      expanded=expanded or {table.unpack(arguments,1,i-1)}
      local members
      if arg.selector=='array' then
        local array=scope and scope[arg.name.key]
        if not array then reject(arg,'SEM-ARRAY','Undeclared array '..arg.name.raw) end
        members=array.members
      elseif scope then
        members=scope['\0members'](arg.selector,arg.name.key)
      end
      if not members or #members==0 then reject(arg,'SEM-ARRAY','No members for OF '..arg.name.raw) end
      if #members+#expanded>32767 then reject(arg,'SEM-ARRAY','OF list exceeds 32767 arguments') end
      for _,name in ipairs(members) do
        expanded[#expanded+1]={tag='VariableRef',name=name,span=arg.span}
      end
    elseif expanded then
      expanded[#expanded+1]=arg
    end
  end
  return expanded or arguments
end

-- ARRAY declarations and DATA-step KEEP/DROP share list syntax.
function M.members(entries,at,variables,invalid,check_size)
  local members={}
  local lists={_all_='all',_numeric_='numeric',_character_='character'}
  while entries[at] and entries[at].kind=='Identifier' do
    local first=entries[at].value
    at=at+1
    if entries[at] and entries[at].value=='-' then
      local last=entries[at+1] and entries[at+1].kind=='Identifier' and entries[at+1].value
      local prefix,start=first.raw:match('^(.-)(%d+)$')
      local end_prefix,finish
      if last then end_prefix,finish=last.raw:match('^(.-)(%d+)$') end
      local start_num,end_num=integer(start),integer(finish)
      if first.quoted or not last or last.quoted or not start_num or not end_num or
          prefix:lower()~=end_prefix:lower() or end_num<start_num or
          start:sub(1,1)=='0' and #finish<#start then
        invalid('Expected an ascending numbered variable range')
      end
      check_size(#members+end_num-start_num+1)
      local width=#start>1 and start:sub(1,1)=='0' and #start or 1
      for i=start_num,end_num do
        members[#members+1]=nodes.identifier(prefix..string.format('%0'..width..'d',i))
      end
      at=at+2
    else
      local list=not first.quoted and lists[first.key]
      if entries[at] and entries[at].kind=='Colon' then
        list,at='prefix',at+1
      end
      if list then
        local expanded=variables(list,first.key)
        if #expanded==0 then invalid('Variable list is empty: '..first.raw) end
        check_size(#members+#expanded)
        for _,member in ipairs(expanded) do members[#members+1]=member end
      else
        check_size(#members+1)
        members[#members+1]=first
      end
    end
  end
  return members,at
end

function M.declaration(st, reject, variables, remaining)
  local entries=st.entries
  local function invalid(message) reject(st,'SEM-ARRAY',message) end
  local function check_size(count)
    if count>(remaining or M.max_members) then
      invalid('ARRAY declarations exceed the DATA step limit of '..M.max_members..' elements')
    end
  end
  local name=entries[1] and entries[1].kind=='Identifier' and entries[1].value
  local dims=entries[2] and entries[2].tokens
  if not name or not dims or #st.options>0 then
    invalid('Expected ARRAY name followed by dimensions')
  end
  local size,inferred=nil,#dims==1 and dims[1]=='*'
  local dimensions={}
  if not inferred then
    local at=1
    local function bound()
      local sign=1
      if dims[at]=='-' or dims[at]=='+' then
        sign=dims[at]=='-' and -1 or 1
        at=at+1
      end
      local value=integer(dims[at])
      at=at+1
      return value and sign*value
    end
    size=1
    while true do
      local lo,hi=1,bound()
      if dims[at]==':' then
        lo,at=hi,at+1
        hi=bound()
      end
      if not lo or not hi or hi<lo or at<=#dims and dims[at]~=',' then
        invalid('Expected positive array sizes or constant lower:upper ranges')
      end
      if #dimensions>=32 then invalid('Too many array dimensions (maximum 32)') end
      local extent=hi-lo+1
      size=size*extent
      check_size(size)
      dimensions[#dimensions+1]={lower=lo,upper=hi,size=extent,name=name}
      if at>#dims then break end
      at=at+1
    end
  end
  local at=3
  local character=entries[at] and entries[at].value=='$'
  if character then at=at+1 end
  local length=entries[at] and entries[at].token_type=='number' and integer(entries[at].value) or nil
  if length then
    if character and (length<1 or length>32767) or not character and length~=8 then
      invalid('Expected a valid character length or numeric length 8')
    end
    at=at+1
  end
  local temporary=entries[at] and entries[at].kind=='Identifier' and entries[at].value.key=='_temporary_'
  if temporary then at=at+1 end
  local members={}
  if not temporary then
    members,at=M.members(entries,at,variables,invalid,check_size)
  end
  local initializers=entries[at] and entries[at].kind=='Group' and entries[at].tokens or nil
  if initializers then at=at+1 end
  if entries[at] then invalid('Expected variable names followed by optional initial values') end
  size=inferred and #members or size
  if not size or size<1 or #members>0 and #members~=size then
    invalid('Array dimension must match its number of elements')
  end
  if not temporary and #members==0 then
    for i=1,size do members[i]=nodes.identifier(name.raw..i) end
  end
  local values={}
  if initializers then
    local i=1
    while i<=#initializers do
      local token=initializers[i]
      i=i+1
      if token~=',' then
        local count=1
        if initializers[i]=='*' then
          count=integer(token)
          token=initializers[i+1] or ''
          i=i+2
          if not count or count<1 then invalid('Expected a positive ARRAY initializer repeat count') end
        end
        local sign
        if token=='+' or token=='-' then
          sign,token=token,initializers[i] or ''
          i=i+1
        end
        local lit=literals.scan(token,1)
        if not lit or lit.invalid or lit.span.end_offset~=#token+1 or sign and lit.kind~='number' or
            (lit.kind~='number' and lit.kind~='string' and lit.kind~='missing') then
          invalid('ARRAY initializers require simple numeric or character literals')
        end
        if sign=='-' then
          lit.value=type(lit.value)=='number' and -lit.value or '-'..lit.value
        end
        lit.tag,lit.span='Literal',st.span
        if #values+count>size then invalid('Too many ARRAY initial values') end
        for _=1,count do values[#values+1]=lit end
      end
    end
  end
  if inferred then dimensions[1]={lower=1,upper=size,size=size,name=name} end
  return {name=name,members=members,size=size,dimensions=dimensions,length=length,
    character=character,temporary=temporary,values=values}
end

return M
