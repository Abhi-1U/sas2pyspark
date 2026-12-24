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

--- Compile the supported SAS character operations to Spark scalar expressions.
local M={functions={}}
local signatures={
  COUNTW={min=1,max=3,kinds={'character','character','character'}},
  SCAN={min=2,max=4,kinds={'character','numeric','character','character'},length=200},
  SUBSTR={min=2,max=3,kinds={'character','numeric','numeric'},length='source'},
  COMPRESS={min=1,max=3,kinds={'character','character','character'},length='source'},
  CATX={min=2,max=32767,kinds={'character'},length=200},
  INDEX={min=2,max=2,kinds={'character','character'}},
  PRXMATCH={min=2,max=2,kinds={'character','character'}},
}
-- SAS hash functions return raw bytes in a character field. Never convert
-- the digest to a UTF-8 string on the way to a $HEXw. format or table.
M.digests={MD5=16,SHA1=20,SHA224=28,SHA256=32,SHA384=48,SHA512=64}
function M.byte_width(arg)
  if arg.type.semantic_kind~='digest' and (arg.version_id or arg.column_id) then return arg.type.length end
end

function M.bytes(sql,width)
  if width then return "RPAD(COALESCE(CAST("..sql.." AS BINARY), X''), "..width..", X'20')" end
  return 'CAST('..sql..' AS BINARY)'
end

function M.prefix_compare(left,right,op)
  local width='LEAST(LENGTH(p.a), LENGTH(p.b))'
  local a,b='SUBSTRING(p.a, 1, '..width..')','SUBSTRING(p.b, 1, '..width..')'
  local test=a..' '..op..' '..b
  if op=='=' or op=='<>' then
    test='('..width..' > 0 AND '..a..' = '..b..')'
    if op=='<>' then test='NOT '..test end
  end
  -- Bind each operand once, including expressions with runtime lengths.
  local pair="NAMED_STRUCT('a', COALESCE("..M.bytes(left)..", X''), 'b', COALESCE("..M.bytes(right)..", X''))"
  return 'ELEMENT_AT(TRANSFORM(ARRAY('..pair..'), p -> '..test..'), 1)'
end

for name,size in pairs(M.digests) do
  signatures[name]={min=1,max=1,kinds={'character'},length=size}
  M.functions[name]=function(args,node)
    local bytes=M.bytes(args[1],node.resolved_signature.byte_width)
    local encoded
    if name=='MD5' or name=='SHA1' then encoded=name..'('..bytes..')'
    else encoded='SHA2('..bytes..', '..(size*8)..')' end
    return 'UNHEX('..encoded..')'
  end
end

local classes={a='A-Za-z',d='0-9',s='\\x09-\\x0D ',p='\\x21-\\x2F\\x3A-\\x40\\x5B-\\x60\\x7B-\\x7E',
  l='a-z',u='A-Z',x='0-9A-Fa-f',c='\\x00-\\x1F\\x7F',w='\\x20-\\x7E',
  f='A-Za-z_',n='A-Za-z0-9_',h='\\x09'}

local function constant(arg,reject,node)
  if not arg then return nil end
  if arg.kind~='literal' then reject(node,'FUNC-CHAR-CONSTANT','Expected a constant character option') end
  return arg.value
end

local function char_class(chars,modifiers,allowed,reject,node)
  local members={}
  for offset=1,#chars do
    local byte=chars:byte(offset)
    if byte>127 then reject(node,'FUNC-CHAR-ASCII','Delimiter and character lists require ASCII') end
    members[#members+1]=('\\x%02X'):format(byte)
  end
  for modifier in modifiers:gmatch('.') do
    if classes[modifier] then members[#members+1]=classes[modifier]
    elseif not allowed[modifier] then reject(node,'FUNC-CHAR-MODIFIER','Unsupported character modifier '..modifier) end
  end
  local keep=modifiers:find('k',1,true)
  if #members==0 then return keep and '(?s:.)' or '(?!)' end
  return (modifiers:find('i',1,true) and '(?i)' or '')..
    '['..(keep and '^' or '')..table.concat(members)..']'
end

-- SQL-only jobs cannot use the error-aware Python kernel. Catch malformed
-- delimiters without interpreting Java regex syntax as Lua patterns.
local function balanced_pattern(body,flags)
  local groups,classes,quoted=0,0,false
  local i=1
  while i<=#body do
    local c=body:sub(i,i)
    if quoted then
      if body:sub(i,i+1)=='\\E' then quoted=false;i=i+1 end
    elseif c=='\\' then
      if i==#body then return false end
      quoted=body:sub(i+1,i+1)=='Q'
      i=i+1
    elseif c=='#' and flags:find('x',1,true) then
      i=body:find('[\r\n]',i) or #body
    elseif c=='[' then
      classes=classes+1
      if body:sub(i+1,i+1)=='^' then i=i+1 end
      if body:sub(i+1,i+1)==']' then i=i+1 end
    elseif classes>0 then
      if c==']' then classes=classes-1 end
    elseif c=='(' then groups=groups+1
    elseif c==')' then
      groups=groups-1
      if groups<0 then return false end
    end
    i=i+1
  end
  return groups==0 and classes==0
end

function M.resolve(node,name,arguments,resolve,reject)
  local spec=signatures[name]
  if #arguments<spec.min or #arguments>spec.max then reject(node,'FUNC-ARITY','Invalid '..name..' argument count') end
  local args={}
  for i,argument in ipairs(arguments) do
    local arg=resolve(argument)
    if arg.type.kind~=(spec.kinds[i] or 'character') then
      reject(argument,'FUNC-TYPE',name..' argument '..i..' requires SAS '..(spec.kinds[i] or 'character'))
    end
    args[i]=arg
  end
  local extra={}
  if M.digests[name] then
    extra.byte_width=M.byte_width(args[1])
  elseif name=='SCAN' or name=='COUNTW' or name=='COMPRESS' then
    local scan=name=='SCAN'
    local chars=constant(args[scan and 3 or 2],reject,node) or (name~='COMPRESS' and ' !$%&()*+,-./;<^|' or ' ')
    local modifiers=(constant(args[scan and 4 or 3],reject,node) or ''):lower()
    extra.pattern=char_class(chars,modifiers,{i=true,k=true,o=true,m=name~='COMPRESS'},reject,node)
    extra.keep_empty=name~='COMPRESS' and modifiers:find('m',1,true)~=nil
  elseif name=='PRXMATCH' then
    local pattern=constant(args[1],reject,node)
    local body,flags=pattern:match('^/(.*)/([imsx]*)$')
    if not body or body:find('(?P',1,true) or body:find('(?(',1,true) or body:find('\\K',1,true) then
      reject(node,'FUNC-PRX','Expected a Java-compatible SAS /pattern/ with optional i, m, s, or x flags')
    end
    if not balanced_pattern(body,flags) then
      reject(node,'FUNC-PRX','Unbalanced PRXMATCH pattern or trailing escape')
    end
    extra.pattern=(flags~='' and '(?'..flags..')' or '')..body
  end
  local length=spec.length=='source' and args[1].type.length or spec.length
  return {kind='call',function_id=name,args=args,
    type=length and {kind='character',length=length,semantic_kind=M.digests[name] and 'digest' or nil} or {kind='numeric'},
    resolved_signature=extra,span=node.span,semantics={replay_safe=true}}
end

local function str(sql) return "COALESCE("..sql..", '')" end

function M.functions.SUBSTR(args)
  local src,pos,len=table.unpack(args)
  src=str(src)
  pos='TRY_CAST('..pos..' AS INT)'
  local rest='SUBSTRING('..src..', '..pos..')'
  if len then
    len='TRY_CAST('..len..' AS INT)'
    rest='CASE WHEN '..len..' > 0 THEN SUBSTRING('..src..', '..pos..', '..len..') ELSE '..rest..' END'
  end
  return 'CASE WHEN '..pos..' >= 1 THEN '..rest.." ELSE '' END"
end

function M.functions.INDEX(args)
  local source=str(args[1])
  local excerpt="COALESCE(NULLIF("..args[2]..", ''), ' ')"
  return "ELEMENT_AT(TRANSFORM(ARRAY(NAMED_STRUCT('source', "..source..", 'match_pos', INSTR("..
    source..', '..excerpt..'))), location -> CASE WHEN location.match_pos = 0 THEN 0 '..
    'ELSE OCTET_LENGTH(SUBSTRING(location.source, 1, location.match_pos - 1)) + 1 END), 1)'
end

function M.functions.CATX(args)
  local fields={}
  for i=2,#args do fields[#fields+1]="NULLIF(TRIM("..args[i].."), '')" end
  return 'SUBSTRING(CONCAT_WS('..str(args[1])..', '..table.concat(fields,', ')..'), 1, 200)'
end

function M.functions.COMPRESS(args,node,ctx)
  local pattern=ctx.dialect.render_literal(node.resolved_signature.pattern,{kind='character'})
  return 'REGEXP_REPLACE('..str(args[1])..', '..pattern..", '')"
end

function M.functions.SCAN(args,node,ctx)
  local spec=node.resolved_signature
  local pattern=ctx.dialect.render_literal(spec.pattern,{kind='character'})
  local src=str(args[1])
  local index='TRY_CAST('..args[2]..' AS INT)'
  local split='SPLIT('..src..', '..pattern..', -1)'
  if not spec.keep_empty then split="FILTER("..split..", x -> x <> '')" end
  return "COALESCE(SUBSTRING(TRY_ELEMENT_AT("..split..', NULLIF('..index..", 0)), 1, 200), '')"
end

function M.functions.COUNTW(args,node,ctx)
  local spec=node.resolved_signature
  local pattern=ctx.dialect.render_literal(spec.pattern,{kind='character'})
  local parts='SPLIT('..str(args[1])..', '..pattern..', -1)'
  if not spec.keep_empty then parts="FILTER("..parts..", x -> x <> '')" end
  return 'SIZE('..parts..')'
end

function M.functions.PRXMATCH(args,node,ctx)
  local pattern=ctx.dialect.render_literal(node.resolved_signature.pattern,{kind='character'})
  -- Spark 3.5 reports Java UTF-16 offsets. Slice in those units before
  -- counting UTF-8 bytes, including when the prefix contains surrogate pairs.
  local source=str(args[2])
  return "ELEMENT_AT(TRANSFORM(ARRAY(NAMED_STRUCT('src', "..source..
    ", 'pos', REGEXP_INSTR("..source..", "..pattern.."))), loc -> CASE WHEN loc.pos = 0 THEN 0 "..
    "ELSE OCTET_LENGTH(DECODE(SUBSTRING(ENCODE(loc.src, 'UTF-16LE'), 1, "..
    "2 * (loc.pos - 1)), 'UTF-16LE')) + 1 END), 1)"
end

function M.functions.SAS_RESIZE(args,node)
  if node.resolved_signature.binary then return M.bytes(args[1],node.resolved_signature.length) end
  return 'RPAD(COALESCE('..args[1]..", ''), "..node.resolved_signature.length..", ' ')"
end

return M
