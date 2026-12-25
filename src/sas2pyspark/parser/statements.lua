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

-- DATA-step statement syntax. No PDV or SQL decisions belong here.
-- Expression integration: ctx.expressions.parse(source, start_pos, {stop_pos=exclusive_end, ...ctx})
-- must return expr, next_pos, diagnostics. ctx.expressions defaults to parser.expressions.
local lpeg = require('lpeg')
local P, R, S, C = lpeg.P, lpeg.R, lpeg.S, lpeg.C
local M = {}
local nodes = require('sas2pyspark.ast.nodes')
local format_spec = require('sas2pyspark.lexer.tokens').format_spec * lpeg.Cp()
local literals = require('sas2pyspark.lexer.literals')
local alpha = R('az','AZ') + P('_')
local alnum = alpha + R('09')
local ident = C(alpha * alnum^0)
local digits = R('09')^1
local number = C((digits * (P('.') * R('09')^0)^-1 + P('.') * digits) *
  (S('eE') * S('+-')^-1 * digits)^-1)
local spaces = S(' \t\r\n')^1
local punct = C(S(';,()[]{}=+-*/<>:.$'))
local two = C(P('<=') + P('>=') + P('~=') + P('^=') + P('||') + P('**') + P('><'))

local function diag(code, msg, span)
  return {code=code, severity='error', message=msg, span=span, notes={}, hints={}}
end
local span = require('sas2pyspark.lexer.span').at

local function node(src, kind, a, b, fields)
  fields=fields or {}; fields.kind=kind; fields.span=span(src,a,b)
  fields.recognized = kind ~= 'UnsupportedStatement'
  return fields
end
local function tokens(src, start, limit)
  local out, i, n = {}, start or 1, (limit or (#src+1))-1
  while i <= n do
    local blank=lpeg.match(spaces * lpeg.Cp(),src,i)
    if blank then i=blank
    elseif src:sub(i,i+1)=='/*' then
      local endat=src:find('*/',i+2,true)
      if not endat then out[#out+1]={v='<unterminated-comment>',a=i,b=n+1}; break end
      i=endat+2
    else
      local raw, typ
      local q=src:sub(i,i)
      if q=="'" or q=='"' then
        local j=i+1
        while j<=n do
          if src:sub(j,j)==q then
            if src:sub(j+1,j+1)==q then j=j+2 else j=j+1; break end
          else j=j+1 end
        end
        if src:sub(j,j):lower()=='n' then j=j+1; typ='name' else typ='string' end
        raw=src:sub(i,j-1)
      else
        raw=lpeg.match(ident,src,i); typ='ident'
        if not raw then raw=lpeg.match(number,src,i); typ='number' end
        if not raw then raw=lpeg.match(two,src,i); typ='operator' end
        if not raw then raw=lpeg.match(punct,src,i); typ='punct' end
        if not raw then raw=src:sub(i,i); typ='unknown' end
      end
      out[#out+1]={v=raw,upper=raw:upper(),typ=typ,a=i,b=i+#raw}
      i=i+#raw
    end
  end
  out[#out+1]={v='<eof>',upper='<EOF>',typ='eof',a=n+1,b=n+1}
  return out
end
local function identifier(t)
  if not t or (t.typ~='ident' and t.typ~='name') then return nil end
  local raw=t.v
  if t.typ=='name' and #raw==3 then return nil end
  return nodes.identifier(raw)
end
local Parser={}; Parser.__index=Parser
function Parser:peek(k) return self.ts[self.i+(k or 0)] or self.ts[#self.ts] end
function Parser:is(s) return self:peek().upper==s end
function Parser:take() local t=self:peek(); if t.typ~='eof' then self.i=self.i+1 end; return t end
function Parser:accept(s) if self:is(s) then return self:take() end end
function Parser:expect(s)
  local t=self:accept(s)
  if not t then self.errors[#self.errors+1]=diag('PAR-101','Expected '..s,span(self.src,self:peek().a,self:peek().b)) end
  return t
end
function Parser:where() return self:peek().a end
function Parser:read_name()
  local t=self:peek(); local id=identifier(t)
  if id then self:take(); return id end
  self.errors[#self.errors+1]=diag('PAR-102','Expected identifier',span(self.src,t.a,t.b)); return nil
end

function Parser:inline_input()
  local first=self:take().a
  local fields={}
  while not self:is(';') and self:peek().typ~='eof' do
    local name=self:read_name()
    if not name then return self:unsupported(first,'Expected list INPUT variable names') end
    local character=self:accept('$')~=nil
    local informat
    if self:accept(':') then
      local after
      informat,after=lpeg.match(format_spec,self.src,self:where())
      if not informat then return self:unsupported(first,'Expected an informat after the INPUT colon') end
      while self:where()<after and self:peek().typ~='eof' do self:take() end
    end
    fields[#fields+1]={name=name,character=character,informat=informat}
  end
  return node(self.src,'InputStatement',first,self:semicolon(),{fields=fields})
end

function Parser:inline_infile()
  local first=self:take().a
  local file=self:take().upper
  if not ({DATALINES=true,DATALINES4=true,CARDS=true,CARDS4=true})[file] then
    return self:unsupported(first,'INFILE supports inline DATALINES or CARDS only')
  end
  local opts={}
  while not self:is(';') and self:peek().typ~='eof' do
    local key=self:take().upper
    if key=='DLM' or key=='DELIMITER' then
      if opts.delimiter or not self:accept('=') then
        return self:unsupported(first,'Expected one DLM= or DELIMITER= declaration')
      end
      local literal,issues=literals.scan(self.src,self:where())
      local delimiter
      if literal and #issues==0 then
        if literal.kind=='string' then delimiter=literal.value
        elseif literal.kind=='hex_string' and #literal.value==2 then
          delimiter=string.char(tonumber(literal.value,16))
        end
      end
      if not delimiter or #delimiter~=1 or delimiter:match('[%z\r\n]') or delimiter:byte()>127 then
        return self:unsupported(first,'DLM= requires one ASCII delimiter')
      end
      while self:where()<literal.span.end_offset and self:peek().typ~='eof' do self:take() end
      opts.delimiter=delimiter
    elseif key=='DSD' and not opts.dsd then opts.dsd=true
    elseif (key=='MISSOVER' or key=='TRUNCOVER') and not opts.short_records then opts.short_records=true
    else return self:unsupported(first,'Unsupported inline INFILE option '..tostring(key)) end
  end
  if opts.dsd and (opts.delimiter=='"' or opts.delimiter=="'") then
    return self:unsupported(first,'DSD requires a delimiter other than a quote')
  end
  return node(self.src,'InlineInfileStatement',first,self:semicolon(),{options=opts})
end
function Parser:unsupported(a, reason, stop)
  local parts={}; local depth=0
  while self:peek().typ~='eof' do
    local t=self:peek()
    if depth==0 and (t.upper==';' or (stop and stop[t.upper])) then break end
    if t.v=='(' or t.v=='[' then depth=depth+1
    elseif t.v==')' or t.v==']' then depth=math.max(0,depth-1) end
    parts[#parts+1]=self:take().v
  end
  local term=self:accept(';'); local b=term and term.b or self:peek().a
  local n=node(self.src,'UnsupportedStatement',a,b,{raw=self.src:sub(a,b-1),tokens=parts,reason=reason})
  self.errors[#self.errors+1]=diag('PAR-301',reason,n.span)
  return n
end
-- Locate expression boundary without interpreting its grammar. The expression module
-- owns precedence, literals, function calls and the resulting expression AST.
local subscript_end={['[']=']',['{']='}',['(']=')'}
function Parser:expression(stops,where)
  local first=self:peek(); local j=self.i; local depth=0
  while self.ts[j].typ~='eof' do
    local t=self.ts[j]
    if depth==0 and stops[t.upper] then break end
    if subscript_end[t.v] then depth=depth+1
    elseif t.v==')' or t.v==']' or t.v=='}' then
      if depth==0 then break end; depth=depth-1
    end
    j=j+1
  end
  local limit=self.ts[j].a
  if limit==first.a then
    self.errors[#self.errors+1]=diag('PAR-103','Expected expression',span(self.src,first.a,first.b)); return nil
  end
  local exp=self.ctx.expressions
  if not exp then
    local ok, mod=pcall(require,'sas2pyspark.parser.expressions')
    if ok then exp=mod end
  end
  local parse=exp and (exp.parse or exp.parse_expression)
  if not parse then
    self.errors[#self.errors+1]=diag('PAR-302','Expression parser unavailable',span(self.src,first.a,limit))
    self.i=j; return nil
  end
  local context={stop_pos=limit,source=self.src,yearcutoff=self.ctx.yearcutoff,where=where}
  for k,v in pairs(self.ctx) do context[k]=v end
  context.stop_pos=limit
  local ok, expr, nextpos, ds=pcall(parse,self.src,first.a,context)
  if ok then for _,d in ipairs(ds or {}) do self.errors[#self.errors+1]=d end end
  if not ok or expr==nil or (nextpos and nextpos~=limit and self.src:sub(nextpos,limit-1):match('%S')) then
    if ok and ds and #ds > 0 then self.i=j; return nil end
    self.errors[#self.errors+1]=diag('PAR-303','Invalid expression: '..(not ok and tostring(expr) or 'unexpected trailing tokens'),span(self.src,first.a,limit))
    self.i=j; return nil
  end
  self.i=j; return expr
end
function Parser:semicolon() local t=self:expect(';'); return t and t.b or self:where() end
function Parser:assignment(sum)
  local first=self:peek()
  local a=first.a; local target=self:read_name()
  if not target then return self:unsupported(a,'Invalid assignment target') end
  local id=target
  target={tag='VariableRef',name=id,raw=id.raw,key=id.key,quoted=id.quoted,
    span=span(self.src,first.a,first.b)}
  local subscript,extra_indices
  local close=not sum and subscript_end[self:peek().v]
  if close then
    self:take()
    local stops={[close]=true,[',']=true}
    subscript=self:expression(stops)
    while self:accept(',') do
      extra_indices=extra_indices or {}
      extra_indices[#extra_indices+1]=self:expression(stops)
    end
    self:expect(close)
  end
  self:expect(sum and '+' or '=')
  local expr=self:expression({[';']=true})
  local b=self:semicolon()
  return node(self.src,sum and 'SumStatement' or 'Assignment',a,b,
    {target=target,subscript=subscript,extra_indices=extra_indices,value=expr,expression=expr})
end
function Parser:substring_assignment()
  local first=self:take()
  self:expect('(')
  local name=self:read_name()
  if not name then return self:unsupported(first.a,'SUBSTR assignment requires a character variable') end
  self:expect(',')
  local start=self:expression({[',']=true,[')']=true})
  local count=self:accept(',') and self:expression({[')']=true}) or nil
  self:expect(')')
  self:expect('=')
  local replacement=self:expression({[';']=true})
  local finish=self:semicolon()
  if not start or not replacement then return nil end
  local location=span(self.src,first.a,finish)
  local target={tag='VariableRef',name=name,raw=name.raw,key=name.key,quoted=name.quoted,span=location}
  local nil_count=require('sas2pyspark.ast.nodes').literal{kind='missing',value='.',code='.',span=location}
  local call={tag='FunctionCall',name={key='sas_substr_assign'},span=location,
    arguments={target,start,replacement,count or nil_count}}
  return node(self.src,'Assignment',first.a,finish,{target=target,value=call,expression=call})
end
function Parser:where_stmt()
  local a=self:take().a; local expr=self:expression({[';']=true},true)
  return node(self.src,'WhereStatement',a,self:semicolon(),{expression=expr})
end
function Parser:by_stmt()
  local a=self:take().a; local vars={}; local pending,notsorted=false,false
  while not self:is(';') and self:peek().typ~='eof' do
    if self:accept('DESCENDING') then
      if pending then self.errors[#self.errors+1]=diag('PAR-110','Repeated DESCENDING',span(self.src,self:peek(-1).a,self:where())) end
      pending=true
    elseif self:accept('NOTSORTED') then
      if notsorted then self.errors[#self.errors+1]=diag('PAR-110','Repeated NOTSORTED',span(self.src,self:peek(-1).a,self:where())) end
      notsorted=true
      if vars[#vars] then vars[#vars].notsorted=true end
    else
      local name=self:read_name(); if not name then return self:unsupported(a,'Invalid BY variable') end
      vars[#vars+1]={name=name,descending=pending,notsorted=false}
      pending=false
    end
  end
  if pending or #vars==0 then self.errors[#self.errors+1]=diag('PAR-111','Incomplete BY clause',span(self.src,a,self:where())) end
  return node(self.src,'ByStatement',a,self:semicolon(),{variables=vars,notsorted=notsorted})
end
local attribute_keywords={LENGTH=true,FORMAT=true,INFORMAT=true,ATTRIB=true,LABEL=true,KEEP=true,DROP=true,RENAME=true,RETAIN=true,ARRAY=true}
local function collect_group(self, open, close)
  if not self:accept(open) then return nil end
  local elements,depth,current={},1,{}
  while self:peek().typ~='eof' and depth>0 do
    local t=self:take()
    if t.v==open then depth=depth+1
    elseif t.v==close then depth=depth-1 end
    if depth>0 then current[#current+1]=t.v end
  end
  if depth~=0 then self.errors[#self.errors+1]=diag('PAR-112','Unterminated group',span(self.src,self:where(),self:where())) end
  for _,v in ipairs(current) do elements[#elements+1]=v end
  return elements
end
function Parser:attribute()
  local start=self:take(); local kw=start.upper; local entries={}; local options={}
  -- Capture individual pieces as typed tokens, not one opaque tail string.
  -- The later semantic phase interprets attribute-specific combinations.
  while not self:is(';') and self:peek().typ~='eof' do
    local t=self:take()
    local format,after
    if kw=='FORMAT' or kw=='INFORMAT' then format,after=lpeg.match(format_spec,self.src,t.a) end
    if kw=='ARRAY' and t.v=='(' and #entries==1 then
      self.i=self.i-1
      entries[#entries+1]={kind='Dimension',tokens=collect_group(self,'(',')')}
    elseif format then
      while self:where()<after and self:peek().typ~='eof' do self:take() end
      entries[#entries+1]={kind='FormatSpec',value=format}
    elseif t.v=='(' then
      self.i=self.i-1
      entries[#entries+1]={kind='Group',delimiter='()',tokens=collect_group(self,'(',')')}
    elseif t.v=='[' or t.v=='{' and kw=='ARRAY' then
      self.i=self.i-1
      entries[#entries+1]={kind='Dimension',tokens=collect_group(self,t.v,subscript_end[t.v])}
    elseif t.upper=='/' then
      options[#options+1]={kind='OptionSeparator'}
    elseif t.v=='=' then
      entries[#entries+1]={kind='Equals'}
    elseif t.v==':' then
      entries[#entries+1]={kind='Colon'}
    elseif identifier(t) then
      entries[#entries+1]={kind='Identifier',value=identifier(t)}
    else
      entries[#entries+1]={kind='Literal',value=t.v,token_type=t.typ}
    end
  end
  return node(self.src,'AttributeStatement',start.a,self:semicolon(),{attribute=kw,entries=entries,options=options,declarative=true})
end
function Parser:do_block()
  local a=self:take().a
  local loop
  -- WHILE and UNTIL are also legal counted-loop index names.
  local conditional=(self:is('WHILE') or self:is('UNTIL')) and self:peek(1).v~='='
  if not self:is(';') and not conditional then
    local index=identifier(self:peek())
    if not index or self:peek(1).v~='=' then
      return self:unsupported(a,'Expected a counted DO index = start TO stop [BY increment]',{['END']=true})
    end
    self:take()
    self:take()
    loop={index=index,start=self:expression({TO=true,[',']=true,[';']=true})}
    if not self:expect('TO') then
      return self:unsupported(a,'Only a single counted DO range is supported',{['END']=true})
    end
    local stops={BY=true,WHILE=true,UNTIL=true,[',']=true,[';']=true}
    loop.stop=self:expression(stops)
    if self:accept('BY') then loop.increment=self:expression(stops) end
  end
  if self:is('WHILE') or self:is('UNTIL') then
    loop=loop or {}
    loop.test=self:take().v:lower()
    local opened=self:expect('(')
    loop.condition=self:expression({[')']=true,[';']=true})
    if opened or self:is(')') then self:expect(')') end
  end
  if loop and loop.index and not self:is(';') then
    return self:unsupported(a,'Expected one counted DO range with at most one WHILE or UNTIL clause',{['END']=true})
  end
  self:semicolon()
  local statements=self:statement_list({['END']=true,['RUN']=true,['QUIT']=true})
  self:expect('END'); local b=self:semicolon()
  if loop then
    loop.statements=statements
    return node(self.src,loop.index and 'CountedDo' or 'ConditionalDo',a,b,loop)
  end
  return node(self.src,'DoBlock',a,b,{statements=statements})
end
function Parser:if_stmt()
  local a=self:take().a
  local condition=self:expression({THEN=true,[';']=true})
  if self:accept(';') then
    return node(self.src,'SubsettingIf',a,self.ts[self.i-1].b,{condition=condition})
  end
  if not self:expect('THEN') then return self:unsupported(a,'IF without THEN or semicolon') end
  local yes=self:statement()
  if not yes then return self:unsupported(a,'Missing THEN statement') end
  local no=nil
  if self:accept('ELSE') then no=self:statement() end
  return node(self.src,'IfStatement',a,(no or yes).span.end_offset,{condition=condition,then_branch=yes,else_branch=no})
end
-- SELECT groups can have either a single comparison expression or a list
-- of independent WHEN predicates. A bare semicolon is a null action.
function Parser:select_group()
  local start=self:take().a
  local selector,otherwise
  local clauses={}
  if self:accept('(') then
    selector=self:expression({[')']=true,[';']=true})
    self:expect(')')
  end
  self:semicolon()
  local function comments()
    while self:is('*') do self:statement() end
  end
  comments()
  while self:is('WHEN') do
    local first=self:take().a
    local conditions={}
    if not self:expect('(') then return self:unsupported(first,'Expected WHEN (expression)') end
    repeat
      conditions[#conditions+1]=self:expression({[',']=true,[')']=true,[';']=true})
    until not self:accept(',')
    self:expect(')')
    comments()
    local empty=self:accept(';')
    local action=empty and node(self.src,'DoBlock',empty.a,empty.b,{statements={}}) or self:statement()
    if not action then return self:unsupported(first,'Missing WHEN statement') end
    clauses[#clauses+1]=node(self.src,'WhenClause',first,action.span.end_offset,
      {conditions=conditions,action=action})
    comments()
  end
  if #clauses==0 then return self:unsupported(start,'SELECT requires at least one WHEN clause') end
  if self:accept('OTHERWISE') then
    local first=self:where()
    local statements={}
    if not self:accept(';') then
      statements=self:statement_list({END=true,RUN=true,QUIT=true})
      if #statements==0 then return self:unsupported(start,'Missing OTHERWISE statement') end
    end
    otherwise=node(self.src,'DoBlock',first,self:peek(-1).b,{statements=statements})
    comments()
  end
  self:expect('END')
  return node(self.src,'SelectGroup',start,self:semicolon(),
    {selector=selector,clauses=clauses,otherwise=otherwise})
end
function Parser:output_stmt()
  local a=self:take().a; local datasets={}
  while not self:is(';') and self:peek().typ~='eof' do
    local id=self:read_name(); if not id then return self:unsupported(a,'Invalid OUTPUT dataset') end
    datasets[#datasets+1]=id
    if self:accept('.') then
      local member=self:read_name(); if not member then return self:unsupported(a,'Invalid OUTPUT member') end
      datasets[#datasets].member=member
    end
  end
  return node(self.src,'OutputStatement',a,self:semicolon(),{datasets=datasets,explicit=true})
end
function Parser:call_stmt()
  local a=self:take().a; local fn=self:read_name()
  if not fn then return self:unsupported(a,'CALL requires routine name') end
  if fn.key~='sortc' and fn.key~='missing' and fn.key~='prxchange' and fn.key~='prxsubstr' and
      fn.key~='prxnext' and fn.key~='prxposn' and fn.key~='symputx' then
    return self:unsupported(a,'Unsupported CALL routine: '..fn.raw)
  end
  if not self:accept('(') then return self:unsupported(a,'CALL '..fn.raw..' requires arguments') end
  local args={}
  while not self:is(')') and self:peek().typ~='eof' do
    local refs,finish
    if (fn.key=='sortc' or fn.key=='missing') and self:is('OF') then
      refs,finish=require('sas2pyspark.parser.expressions').of_list(self.src,self:where(),#self.src+1,
        function(a,b) return span(self.src,a,b) end)
    end
    if refs then
      for _,ref in ipairs(refs) do args[#args+1]=ref end
      while self:where()<finish do self:take() end
    else
      args[#args+1]=self:expression({[',']=true,[')']=true})
    end
    if not self:accept(',') then break end
    if self:is(')') then return self:unsupported(a,'Expected a CALL argument after comma') end
  end
  self:expect(')')
  return node(self.src,'CallStatement',a,self:semicolon(),{routine=fn,arguments=args})
end
function Parser:statement_list(stops)
  stops=stops or {['<EOF>']=true}; local list={}
  while self:peek().typ~='eof' and not stops[self:peek().upper] do
    local at=self.i
    local stmt=self:statement()
    if stmt then list[#list+1]=stmt end
    if self.i==at then self:take() end
  end
  return list
end
function Parser:hash_declaration()
  local start=self:take().a
  self:take() -- HASH
  local object=self:read_name()
  if not object or not self:accept('(') then return self:unsupported(start,'Expected HASH name(DATASET: ...)') end
  local args={}
  repeat
    local key=self:take().upper
    if (key~='DATASET' and key~='DUPLICATE') or args[key] or not self:accept(':') or self:peek().typ~='string' then
      return self:unsupported(start,'Expected quoted DATASET: and optional DUPLICATE: hash arguments')
    end
    args[key]=literals.scan(self.src,self:take().a).value
  until not self:accept(',')
  if not self:accept(')') or not args.DATASET then return self:unsupported(start,'Expected HASH(DATASET: ...)') end
  return node(self.src,'HashDeclaration',start,self:semicolon(),{object=object,dataset=args.DATASET,duplicate=args.DUPLICATE})
end

local definitions={DEFINEKEY=true,DEFINEDATA=true,DEFINEDONE=true}
function Parser:hash_definition(assigned)
  local start=self:where()
  local target
  if assigned then target=self:read_name(); self:take() end
  local object=self:read_name()
  self:take() -- dot
  local method=self:take().upper
  local fields={}
  if not self:accept('(') then return self:unsupported(start,'Expected ( after hash method') end
  if not self:is(')') then
    repeat
      if self:peek().typ~='string' then return self:unsupported(start,'Expected quoted hash variable names') end
      local value=literals.scan(self.src,self:take().a).value
      if not value:match('^[%a_][%w_]*$') then return self:unsupported(start,'Expected an ordinary hash variable name') end
      fields[#fields+1]=nodes.identifier(value)
    until not self:accept(',')
  end
  if not self:accept(')') or (method=='DEFINEDONE')~=(#fields==0) then
    return self:unsupported(start,'Invalid arguments to '..method)
  end
  return node(self.src,'HashDefinition',start,self:semicolon(),{object=object,method=method,fields=fields,target=target})
end
function Parser:statement()
  local t=self:peek(); local kw=t.upper
  if t.typ=='eof' then return nil end
  -- SAS * ... ; comments are recognized only at statement boundaries.
  if kw=='*' then
    local a=self:take().a
    while not self:is(';') and self:peek().typ~='eof' do self:take() end
    return node(self.src,'CommentStatement',a,self:semicolon(),{})
  end
  if (kw=='DECLARE' or kw=='DCL') and self:peek(1).upper=='HASH' then return self:hash_declaration() end
  if identifier(t) and self:peek(1).v=='.' then
    if definitions[self:peek(2).upper] then return self:hash_definition(false) end
    local call=self:expression({[';']=true})
    if not call or call.tag~='HashCall' then return self:unsupported(t.a,'Expected a hash method') end
    return node(self.src,'HashStatement',t.a,self:semicolon(),{call=call})
  end
  if identifier(t) and self:peek(1).v=='=' and identifier(self:peek(2)) and
      self:peek(3).v=='.' and definitions[self:peek(4).upper] then return self:hash_definition(true) end
  if kw=='SET' and identifier(self:peek(1)) then
    self:take()
    local ref,after,issues=require('sas2pyspark.parser.datastep').parse_dataset_ref(self.src,self:where())
    for _,issue in ipairs(issues) do self.errors[#self.errors+1]=issue end
    if not ref then return self:unsupported(t.a,'Expected descriptor SET dataset') end
    while self:where()<after and self:peek().typ~='eof' do self:take() end
    return node(self.src,'DescriptorSet',t.a,self:semicolon(),{dataset=ref})
  end
  if kw=='IF' then return self:if_stmt() end
  if kw=='DO' then return self:do_block() end
  if kw=='SELECT' and (self:peek(1).v=='(' or self:peek(1).v==';') then return self:select_group() end
  if kw=='WHERE' then return self:where_stmt() end
  if kw=='BY' then return self:by_stmt() end
  if kw=='PUT' and identifier(self:peek(1)) and self:peek(2).v=='$' then
    self:take()
    local field=self:read_name()
    self:take()
    local width=self:peek().upper:match('^VARYING(%d+)$')
    if not width then return self:unsupported(t.a,'Expected $VARYINGw. length') end
    self:take()
    self:expect('.')
    local length=self:read_name()
    return node(self.src,'PutVarying',t.a,self:semicolon(),{field=field,length=length,width=tonumber(width)})
  end
  if kw=='PUT' and self:peek(1).v~='=' and self:peek(1).v~='+' then
    self:take()
    local items={}
    while not self:is(';') do
      local item=self:peek()
      if item.typ=='string' then
        self:take()
        local literal=require('sas2pyspark.lexer.literals').scan(self.src,item.a,self.ctx.yearcutoff)
        if not literal or literal.kind~='string' then return self:unsupported(t.a,'Expected quoted PUT text') end
        items[#items+1]=require('sas2pyspark.ast.nodes').literal(literal)
      elseif identifier(item) then
        items[#items+1]={tag='VariableRef',name=self:read_name(),span=span(self.src,item.a,item.b)}
      else return self:unsupported(t.a,'Expected PUT variables or quoted literals') end
    end
    return node(self.src,'PutList',t.a,self:semicolon(),{items=items})
  end
  if kw=='OUTPUT' then return self:output_stmt() end
  if kw=='CALL' then return self:call_stmt() end
  if kw=='SUBSTR' and self:peek(1).v=='(' then return self:substring_assignment() end
  if kw=='INPUT' and self:peek(1).v~='=' and self:peek(1).v~='+' then
    return self:inline_input()
  end
  if kw=='INFILE' and self:peek(1).v~='=' and self:peek(1).v~='+' then
    return self:inline_infile()
  end
  if kw=='DELETE' or kw=='STOP' then
    self:take(); return node(self.src,kw=='DELETE' and 'DeleteStatement' or 'StopStatement',t.a,self:semicolon())
  end
  if attribute_keywords[kw] and self:peek(1).v~='=' then return self:attribute() end
  if identifier(t) and (self:peek(1).v=='=' or self:peek(1).v=='+' or subscript_end[self:peek(1).v]) then
    return self:assignment(self:peek(1).v=='+')
  end
  if kw=='CONTINUE' or kw=='LEAVE' then
    self:take()
    return node(self.src,kw=='CONTINUE' and 'Continue' or 'Leave',t.a,self:semicolon())
  end
  if kw=='ELSE' then
    return self:unsupported(t.a,'Unmatched ELSE. Check for a missing END; after THEN DO;')
  end
  return self:unsupported(t.a,'Unsupported DATA-step statement: '..t.v)
end
local function new_parser(source,pos,ctx)
  local p=setmetatable({src=source,ts=tokens(source,pos,ctx and ctx.statement_end),i=1,errors={},ctx=ctx or {}},Parser)
  while p:peek().a < (pos or 1) and p:peek().typ~='eof' do p.i=p.i+1 end
  return p
end
function M.parse_statement(source,pos,ctx)
  local p=new_parser(source,pos,ctx)
  local ast=p:statement()
  return ast,p:where(),p.errors
end
local function parse_kind(kind,method)
  return function(source,pos,ctx)
    local p=new_parser(source,pos,ctx)
    local n=p[method](p)
    if n and n.kind~=kind then p.errors[#p.errors+1]=diag('PAR-304','Expected '..kind,n.span) end
    return n,p:where(),p.errors
  end
end
M.assignment=parse_kind('Assignment','assignment')
M.sum_statement=function(source,pos,ctx) local p=new_parser(source,pos,ctx); local n=p:assignment(true); return n,p:where(),p.errors end
M.where_statement=parse_kind('WhereStatement','where_stmt')
M.by_statement=parse_kind('ByStatement','by_stmt')
M.attribute_statement=parse_kind('AttributeStatement','attribute')
M.if_statement=parse_kind('IfStatement','if_stmt')
M.do_block=parse_kind('DoBlock','do_block')
M.statement=M.parse_statement
function M.statement_list(source,pos,ctx,until_pattern_or_context)
  local p=new_parser(source,pos,ctx)
  local stops=until_pattern_or_context or {RUN=true,QUIT=true,['<EOF>']=true}
  return p:statement_list(stops),p:where(),p.errors
end
return M
