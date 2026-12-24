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

--- Source-faithful parser for a deliberately restricted SAS PROC SQL subset.
--- AST nodes contain `kind`, `span`, and structured fields. No SQL is emitted.
--- Requires LPeg for lexical primitives; the recursive parser is context-aware.
local lpeg = require('lpeg')
local P, R, S, C = lpeg.P, lpeg.R, lpeg.S, lpeg.C
local format_spec = require('sas2pyspark.lexer.tokens').format_spec * lpeg.Cp()
local Q = {}
local alpha, digit = R('az','AZ') + P('_'), R('09')
local word_pat = C(alpha * (alpha + digit)^0)
local number_pat = C((digit^1 * (P('.') * digit^0)^-1 + P('.') * digit^1) * (S('eE') * S('+-')^-1 * digit^1)^-1)
local missing_pat = C(P('.') * (S('_') + R('az','AZ'))^-1)
local multi_ops = { '<=', '>=', '<>', '~=', '^=', '!=', '||', '**', '=>', '><' }
local keywords = { SELECT=true, FROM=true, WHERE=true, GROUP=true, HAVING=true,
  ORDER=true, BY=true, JOIN=true, INNER=true, LEFT=true, RIGHT=true, FULL=true,
  CROSS=true, OUTER=true, ON=true, USING=true, UNION=true, ALL=true,
  DISTINCT=true, AS=true, CREATE=true, TABLE=true, PROC=true, SQL=true,
  QUIT=true, CASE=true, WHEN=true, THEN=true, ELSE=true, END=true,
  AND=true, OR=true, NOT=true, IN=true, IS=true, NULL=true, BETWEEN=true,
  LIKE=true, CALCULATED=true, EXISTS=true, ASC=true, DESC=true,
  HAVING=true, LIMIT=true, OFFSET=true, INTO=true, CONNECT=true,
  DISCONNECT=true, EXECUTE=true, CONNECTION=true, TO=true }

local function lex(src, from)
  local tokens, diagnostics = {}, {}
  local n, i = #src, from or 1
  local function put(kind, raw, a, b, value)
    tokens[#tokens+1] = { kind=kind, raw=raw, upper=raw:upper(), start=a, finish=b, value=value }
  end
  while i <= n do
    local ch, nxt = src:sub(i,i), src:sub(i+1,i+1)
    if ch:match('%s') then i=i+1
    elseif ch=='/' and nxt=='*' then
      local e = src:find('*/',i+2,true)
      if not e then diagnostics[#diagnostics+1]={code='LEX-101',severity='error',message='Unterminated block comment',start=i,finish=n}; i=n+1
      else i=e+2 end
    elseif ch=='-' and nxt=='-' then
      local e = src:find('\n',i+2,true); i = e or n+1
    elseif ch=='%' or ch=='&' then
      local a=i; i=i+1
      while i<=n and src:sub(i,i):match('[%w_]') do i=i+1 end
      put('macro',src:sub(a,i-1),a,i-1)
    elseif ch=="'" or ch=='"' then
      local a, quote, payload = i,ch,{}
      i=i+1
      local closed=false
      while i<=n do
        local c=src:sub(i,i)
        if c==quote then
          if src:sub(i+1,i+1)==quote then payload[#payload+1]=quote;i=i+2
          else i=i+1;closed=true;break end
        else payload[#payload+1]=c;i=i+1 end
      end
      local suffix=src:sub(i,i)
      if src:sub(i,i+1):lower()=='dt' and not src:sub(i+2,i+2):match('[%w_]') then
        suffix='dt'; i=i+2
      elseif suffix:match('[nNdDtTbBxX]') and (i>n or not src:sub(i+1,i+1):match('[%w_]')) then i=i+1 else suffix=nil end
      if not closed then diagnostics[#diagnostics+1]={code='LEX-102',severity='error',message='Unterminated quoted literal',start=a,finish=n} end
      local kind = suffix and suffix:lower()=='n' and 'identifier' or 'string'
      put(kind,src:sub(a,i-1),a,i-1,{text=table.concat(payload),suffix=suffix and suffix:lower() or nil,quoted=kind=='identifier'})
    elseif ch=='.' and (nxt=='' or nxt:match('[%s,;%)%]%+%-%*/<>=]') or ((nxt=='_' or nxt:match('[A-Za-z]')) and (i==1 or not src:sub(i-1,i-1):match('[%w_]')) and not src:sub(i+2,i+2):match('[%w_]'))) then
      local value = lpeg.match(missing_pat,src,i)
      if value then put('missing',value,i,i+#value-1); i=i+#value else put('symbol','.',i,i); i=i+1 end
    else
      local w = lpeg.match(word_pat,src,i)
      local num = lpeg.match(number_pat,src,i)
      if w then put('word',w,i,i+#w-1); i=i+#w
      elseif num then put('number',num,i,i+#num-1); i=i+#num
      else
        local matched=false
        for _,op in ipairs(multi_ops) do
          if src:sub(i,i+#op-1)==op then put('symbol',op,i,i+#op-1);i=i+#op;matched=true;break end
        end
        if not matched then
          if ch:match('[%(%)%,%;:%.%*%+%-%/%=%<%>%!%^%~%[%]$?]') then put('symbol',ch,i,i);i=i+1
          else diagnostics[#diagnostics+1]={code='LEX-103',severity='error',message='Unexpected character: '..ch,start=i,finish=i};put('unknown',ch,i,i);i=i+1 end
        end
      end
    end
  end
  put('eof','',n+1,n+1)
  return tokens, diagnostics
end
local locations = require('sas2pyspark.lexer.span')
local function span(source,first,last)
  return locations.at(source,first,last+1)
end
local function ident(t)
  if not t then return nil end
  local quoted=type(t.value)=='table' and t.value.quoted or false
  local name=quoted and t.value.text or t.raw
  return {kind='Identifier',token_start=t.start,key=name:lower(),raw=t.raw,quoted=quoted,name=name}
end
local Parser={};Parser.__index=Parser
function Parser:new(source,pos,opts)
  local toks,diags=lex(source,pos)
  local p=setmetatable({src=source,t=toks,i=1,diagnostics={},opts=opts or {}},self)
  for _,d in ipairs(diags) do d.span=span(source,d.start,d.finish);d.start=nil;d.finish=nil;p.diagnostics[#p.diagnostics+1]=d end
  return p
end
function Parser:at() return self.t[self.i] end
function Parser:peek(k) return self.t[self.i+(k or 1)] or self.t[#self.t] end
function Parser:is(s) local t=self:at();return t.upper==s:upper() end
function Parser:take() local t=self:at();if t.kind~='eof' then self.i=self.i+1 end;return t end
function Parser:accept(s) if self:is(s) then return self:take() end end
function Parser:diag(code,msg,t)
  t=t or self:at()
  self.diagnostics[#self.diagnostics+1]={code=code,severity='error',message=msg,span=span(self.src,t.start,t.finish),notes={},hints={}}
end
function Parser:expect(s)
  local t=self:accept(s);if t then return t end
  self:diag('PAR-101','Expected '..s..', got '..(self:at().raw~='' and self:at().raw or 'end of input'))
  return nil
end
function Parser:node(kind,a,b,fields)
  fields=fields or {};fields.kind=kind;fields.span=span(self.src,a,b);return fields
end
function Parser:name()
  local t=self:at()
  if t.kind=='word' or (t.kind=='identifier') then self:take();return ident(t) end
  self:diag('PAR-102','Expected identifier');return nil
end
function Parser:qualified_name()
  local a=self:at().start
  local items={};local first=self:name();if not first then return nil end
  items[1]=first
  while self:is('.') and (self:peek().kind=='word' or self:peek().kind=='identifier') do
    self:take();items[#items+1]=self:name()
  end
  return self:node('QualifiedName',a,self.t[self.i-1].finish,{parts=items})
end
-- PROC SQL expression precedence differs from DATA-step syntax; no shared Pratt table.
local infix={ OR={1,2}, AND={3,4}, ['=']={7,8}, ['<>']={7,8}, ['~=']={7,8}, ['^=']={7,8}, ['!=']={7,8},
  EQ={7,8}, NE={7,8}, LT={7,8}, LE={7,8}, GT={7,8}, GE={7,8},
  ['<']={7,8}, ['<=']={7,8}, ['>']={7,8}, ['>=']={7,8}, LIKE={7,8},
  ['||']={9,10}, ['+']={11,12}, ['-']={11,12}, ['*']={13,14}, ['/']={13,14}, ['**']={16,15}}
function Parser:expression(minbp)
  minbp=minbp or 0
  local t=self:take();local x
  if t.kind=='number' then x=self:node('NumericLiteral',t.start,t.finish,{value=t.raw})
  elseif t.kind=='missing' then x=self:node('SasMissingLiteral',t.start,t.finish,{code=t.raw})
  elseif t.kind=='string' then
    local suffix=t.value and t.value.suffix
    x=self:node(suffix and 'SasTypedLiteral' or 'StringLiteral',t.start,t.finish,{value=t.value.text,suffix=suffix,raw=t.raw})
  elseif t.upper=='NULL' then x=self:node('NullLiteral',t.start,t.finish)
  elseif t.upper=='CALCULATED' then
    local id=self:name();x=self:node('CalculatedReference',t.start,self.t[self.i-1].finish,{identifier=id})
  elseif t.upper=='NOT' or t.raw=='-' or t.raw=='+' then
    local rhs=self:expression(t.upper=='NOT' and 5 or 15)
    if not rhs then return nil end
    x=self:node('UnaryExpression',t.start,rhs.span.end_offset - 1,{operator=t.upper,rhs=rhs})
  elseif t.upper=='EXISTS' then
    self:expect('(');local query=self:select();local close=self:expect(')')
    x=self:node('ExistsExpression',t.start,(close or self.t[self.i-1]).finish,{query=query})
  elseif t.upper=='CASE' then
    local base=nil; if not self:is('WHEN') then base=self:expression(0) end
    local branches={}
    while self:accept('WHEN') do
      local condition=self:expression(0);self:expect('THEN');local value=self:expression(0)
      branches[#branches+1]=self:node('SqlCaseBranch',condition and condition.span.start_offset or t.start,
        self.t[self.i-1].finish,{condition=condition,value=value})
    end
    if #branches==0 then self:diag('PAR-103','CASE requires at least one WHEN clause') end
    local otherwise=nil;if self:accept('ELSE') then otherwise=self:expression(0) end
    local close=self:expect('END')
    x=self:node('CaseExpression',t.start,(close or self.t[self.i-1]).finish,{base=base,branches=branches,otherwise=otherwise})
  elseif t.raw=='(' then
    if self:is('SELECT') then
      local q=self:select();local close=self:expect(')')
      x=self:node('ScalarSubquery',t.start,(close or self.t[self.i-1]).finish,{query=q})
    else
      x=self:expression(0);self:expect(')')
      if not x then return nil end
    end
  elseif t.raw=='*' then x=self:node('Star',t.start,t.finish)
  elseif t.kind=='word' or t.kind=='identifier' then
    local parts={ident(t)}
    while self:is('.') and (self:peek().kind=='word' or self:peek().kind=='identifier' or self:peek().raw=='*') do
      self:take();local nt=self:take();parts[#parts+1]=nt.raw=='*' and {kind='Wildcard',raw='*'} or ident(nt)
    end
    local last=self.t[self.i-1]
    if self:accept('(') then
      local args,distinct={},false
      if self:accept('DISTINCT') then distinct=true else self:accept('ALL') end
      if not self:is(')') then
        repeat
          local v
          if #args==1 and #parts==1 and (t.upper=='PUT' or t.upper=='INPUT') then
            local quiet=t.upper=='INPUT' and self:accept('?')
            if quiet and self:at().start==quiet.finish+1 then self:accept('?') end
            local start=self:at().start
            local format,after=lpeg.match(format_spec,self.src,start)
            if quiet and not format then self:diag('PAR-SQL-INPUT','Expected an informat after INPUT modifier') end
            if format then
              while self:at().start<after do self:take() end
              v=self:node('StringLiteral',start,after,{value=format})
            end
          end
          local omitted_lists={COMPRESS=1,SCAN=2,COUNTW=1,FINDC=1,FINDW=2}
          if #parts==1 and omitted_lists[t.upper]==#args and self:is(',') then
            local at=self:at()
            v=self:node('StringLiteral',at.start,at.finish,{value=''})
          elseif #parts==1 and t.upper=='COLLATE' and #args==1 and self:is(',') then
            local at=self:at()
            v=self:node('NullLiteral',at.start,at.finish,{})
          end
          v=v or self:expression(0);if not v then break end
          args[#args+1]=v
        until not self:accept(',')
      end
      local close=self:expect(')')
      x=self:node('CallExpression',t.start,(close or self.t[self.i-1]).finish,{callee=parts,args=args,distinct=distinct})
    else x=self:node('ColumnReference',t.start,last.finish,{parts=parts}) end
  else
    self.i=math.max(1,self.i-1);self:diag('PAR-103','Expected SQL expression');return nil
  end
  while true do
    local op=self:at();local upper=op.upper
    if upper=='IS' and 7>=minbp then
      self:take();local neg=self:accept('NOT')~=nil
      local null=self:accept('MISSING') or self:expect('NULL')
      x=self:node('IsNullExpression',x.span.start_offset,(null or self.t[self.i-1]).finish,{value=x,negated=neg})
    elseif (upper=='IN' or upper=='BETWEEN' or upper=='LIKE' or upper=='CONTAINS' or upper=='NOT') and 7>=minbp then
      local neg=false;if upper=='NOT' then
        local nextup=self:peek().upper
        if nextup~='IN' and nextup~='BETWEEN' and nextup~='LIKE' and nextup~='CONTAINS' then break end
        self:take();neg=true;upper=self:at().upper
      end
      self:take()
      if upper=='IN' then
        self:expect('(');local vals,subquery={},nil
        if self:is('SELECT') then subquery=self:select()
        elseif not self:is(')') then repeat vals[#vals+1]=self:expression(0) until not self:accept(',') end
        local close=self:expect(')')
        x=self:node('InExpression',x.span.start_offset,(close or self.t[self.i-1]).finish,{value=x,values=vals,subquery=subquery,negated=neg})
      elseif upper=='BETWEEN' then
        local low=self:expression(8);self:expect('AND');local high=self:expression(8)
        x=self:node('BetweenExpression',x.span.start_offset,self.t[self.i-1].finish,{value=x,low=low,high=high,negated=neg})
      else
        local rhs=self:expression(8)
        local escape=upper=='LIKE' and self:accept('ESCAPE') and self:expression(8)
        x=self:node(upper=='LIKE' and 'LikeExpression' or 'ContainsExpression',x.span.start_offset,self.t[self.i-1].finish,
          {value=x,pattern=rhs,negated=neg,escape=escape})
      end
    else
      local b=infix[upper]
      if not b or b[1]<minbp then break end
      self:take();local rhs=self:expression(b[2]);if not rhs then break end
      x=self:node('BinaryExpression',x.span.start_offset,rhs.span.end_offset - 1,{operator=upper,lhs=x,rhs=rhs})
    end
  end
  return x
end
function Parser:options()
  local opts={}
  if not self:accept('(') then return opts end
  while not self:is(')') and self:at().kind~='eof' do
    local a=self:at().start;local key=self:name();if not key then break end
    local val=nil
    if self:accept('=') then
      if self:is('(') then
        self:take();val={};while not self:is(')') and self:at().kind~='eof' do
          val[#val+1]=self:expression(0);if not self:accept(',') then break end
        end;self:expect(')')
      else val=self:expression(0) end
    end
    opts[#opts+1]=self:node('DatasetOption',a,self.t[self.i-1].finish,{name=key,value=val})
    if not self:accept(',') and not (self:at().kind=='word' and self:peek().raw=='=') then break end
  end
  self:expect(')');return opts
end
function Parser:table()
  local a=self:at().start;local node
  if self:accept('(') then
    if self:is('SELECT') then
      local query=self:select();self:expect(')');node=self:node('SubqueryTable',a,self.t[self.i-1].finish,{query=query})
    else self:diag('PAR-104','Expected SELECT in derived table');return nil end
  else
    local name=self:qualified_name();if not name then return nil end
    local options=self:options()
    node=self:node('TableReference',a,self.t[self.i-1].finish,{name=name,dataset_options=options})
    if name.parts[1].key=='dictionary' then
      node.unsupported=true;self:diag('PAR-302','Dictionary tables are outside this subset',self.t[self.i-1])
    end
  end
  local alias=nil
  if self:accept('AS') then alias=self:name()
  elseif self:at().kind=='word' and not keywords[self:at().upper] then alias=self:name() end
  node.alias=alias;node.span=span(self.src,a,self.t[self.i-1].finish)
  return node
end
function Parser:join()
  local a=self:at().start;local jt='INNER'
  if self:is('LEFT') or self:is('RIGHT') or self:is('FULL') or self:is('INNER') or self:is('CROSS') then jt=self:take().upper;self:accept('OUTER') end
  self:expect('JOIN');local right=self:table();local on,using=nil,nil
  if self:accept('ON') then on=self:expression(0)
  elseif self:accept('USING') then
    using={};self:expect('(')
    repeat using[#using+1]=self:name() until not self:accept(',')
    self:expect(')')
  elseif jt~='CROSS' then self:diag('PAR-105','JOIN must have ON or USING in the supported subset') end
  return self:node('JoinClause',a,self.t[self.i-1].finish,{join_type=jt,table=right,on=on,using=using})
end
function Parser:select_item()
  local a=self:at().start;local expr=self:expression(0);if not expr then return nil end
  local alias,format,length
  -- Bare FORMAT and LENGTH can still be implicit aliases.
  local modifier=self:is('FORMAT') and
    (self:peek().raw=='=' or lpeg.match(format_spec,self.src,self:peek().start))
    or self:is('LENGTH') and self:peek().raw=='='
  if not modifier and self:at().kind=='word' and not keywords[self:at().upper] then
    alias=self:name()
  end
  while true do
    if not alias and self:accept('AS') then
      alias=self:name()
    elseif self:accept('FORMAT') then
      if format then self:diag('PAR-SQL-FORMAT','Duplicate FORMAT modifier');break end
      self:accept('=')
      local after
      format,after=lpeg.match(format_spec,self.src,self:at().start)
      if not format then
        self:diag('PAR-SQL-FORMAT','Expected a SAS format such as DATE9. or COMMA12.2')
        break
      end
      while self:at().start<after do self:take() end
    elseif self:accept('LENGTH') then
      if length then self:diag('PAR-SQL-LENGTH','Duplicate LENGTH modifier');break end
      if not self:accept('=') or not self:at().raw:match('^%d+$') then
        self:diag('PAR-SQL-LENGTH','Expected LENGTH= followed by an integer')
        break
      end
      length=tonumber(self:take().raw)
    else break end
  end
  return self:node('SelectItem',a,self.t[self.i-1].finish,{expression=expr,alias=alias,format=format,length=length})
end
function Parser:select_core()
  local open=self:expect('SELECT');if not open then return nil end
  local distinct=self:accept('DISTINCT')~=nil
  local items={}
  repeat
    local it=self:select_item();if not it then break end
    items[#items+1]=it
  until not self:accept(',')
  local into_token=self:accept('INTO')
  local into
  if into_token and self:expect(':') then
    local name=self:name()
    if name then
      local trimmed=self:accept('TRIMMED')~=nil
      local separator,last
      if self:accept('SEPARATED') then
        self:expect('BY')
        local token=self:at()
        if token.kind~='string' or token.value.suffix then
          self:diag('PAR-304','Expected quoted SQL macro list separator',token)
        else separator=self:take().value.text end
      elseif self:accept('-') then
        self:expect(':')
        last=self:name()
      end
      into=self:node('IntoMacro',into_token.start,self.t[self.i-1].finish,
        {name=name,trimmed=trimmed,separator=separator,last=last})
    end
  end
  local from,where,group_by,having,order_by={},nil,{},nil,{}
  local joins={}
  if self:accept('FROM') then
    local first=self:table();if first then from[1]=first end
    while true do
      if self:accept(',') then local t=self:table();if t then from[#from+1]=t end
      elseif self:is('JOIN') or self:is('INNER') or self:is('LEFT') or self:is('RIGHT') or self:is('FULL') or self:is('CROSS') then
        joins[#joins+1]=self:join()
      else break end
    end
  end
  if self:accept('WHERE') then where=self:expression(0) end
  if self:accept('GROUP') then
    self:expect('BY');repeat group_by[#group_by+1]=self:expression(0) until not self:accept(',')
  end
  if self:accept('HAVING') then having=self:expression(0) end
  if self:accept('ORDER') then
    self:expect('BY')
    repeat
      local a=self:at().start;local exp=self:expression(0)
      local dir='ASC';if self:is('ASC') or self:is('DESC') then dir=self:take().upper end
      order_by[#order_by+1]=self:node('OrderItem',a,self.t[self.i-1].finish,{expression=exp,direction=dir})
    until not self:accept(',')
  end
  local clauses={'SELECT'}
  if #from>0 then clauses[#clauses+1]='FROM' end
  if where then clauses[#clauses+1]='WHERE' end
  if #group_by>0 then clauses[#clauses+1]='GROUP BY' end
  if having then clauses[#clauses+1]='HAVING' end
  if #order_by>0 then clauses[#clauses+1]='ORDER BY' end
  -- Detection here is intentionally only a *candidate*. Validation resolves
  -- grouped columns, functional dependencies and actual SAS remerge behavior.
  local aggregate_names={SUM=true,AVG=true,MEAN=true,COUNT=true,N=true,FREQ=true,
    NMISS=true,MIN=true,MAX=true,RANGE=true,STD=true,VAR=true}
  if self.opts.spark_fidelity=='idiomatic' then aggregate_names.MEDIAN=true end
  local function aggregate(e)
    if type(e)~='table' then return false end
    if e.kind=='CallExpression' and #e.args==1 and #e.callee==1 and aggregate_names[e.callee[1].key:upper()] then return true end
    for k,v in pairs(e) do
      if k~='span' and type(v)=='table' then
        if aggregate(v) then return true end
        for _,child in ipairs(v) do if aggregate(child) then return true end end
      end
    end
    return false
  end
  local has_agg=false;for _,it in ipairs(items) do if aggregate(it.expression) then has_agg=true end end
  if having and aggregate(having) then has_agg=true end
  local candidate=has_agg and #group_by==0 and #items>1
  return self:node('SelectStatement',open.start,self.t[self.i-1].finish,{
    distinct=distinct,items=items,into=into,from=from,joins=joins,where=where,
    group_by=group_by,having=having,order_by=order_by,clause_order=clauses,
    aggregate_present=has_agg,remerge_candidate=candidate,
    remerge_requires_semantic_check=has_agg})
end
function Parser:select()
  local base=self:select_core();if not base then return nil end
  local unions={}
  while self:is('UNION') or self:is('OUTER') do
    local outer=self:accept('OUTER')~=nil
    if not self:expect('UNION') then break end
    local all=self:accept('ALL')~=nil
    local corr=(self:accept('CORR') or self:accept('CORRESPONDING'))~=nil
    if corr and not all then all=self:accept('ALL')~=nil end
    if outer and (not corr or all) then
      self:diag('PAR-SQL-UNION','Expected OUTER UNION CORR without ALL')
    end
    local rhs=self:select_core();if not rhs then break end
    unions[#unions+1]={kind='UnionArm',all=all or outer,corresponding=corr,outer=outer,query=rhs,span=rhs.span}
  end
  if #unions==0 then return base end
  return self:node('SetQuery',base.span.start_offset,self.t[self.i-1].finish,{first=base,unions=unions})
end
-- Recover at a *top-level* semicolon: parentheses are balanced by the scanner,
-- which has already kept strings and comments atomic.
function Parser:recover()
  local depth=0
  while self:at().kind~='eof' do
    local t=self:at()
    if depth==0 and (t.raw==';' or (self:is('QUIT') and self:peek().raw==';')) then
      if t.raw==';' then self:take() end
      return
    end
    if t.raw=='(' then depth=depth+1 elseif t.raw==')' then depth=math.max(0,depth-1) end
    self:take()
  end
end
function Parser:unsupported(code,message)
  local a=self:at().start;self:diag(code,message)
  self:recover()
  return self:node('UnsupportedSqlStatement',a,self.t[self.i-1].finish,{
    reason=message,raw=self.src:sub(a,self.t[self.i-1].finish),support_level=3})
end
-- Keep mutation expressions in the ordinary SQL AST. Semantic analysis
-- resolves these against the pre-statement descriptor.
function Parser:mutation()
  local op=self:take()
  local action=op.upper:lower()
  local result={action=action}
  if action=='delete' then self:expect('FROM')
  elseif action=='insert' then self:expect('INTO')
  elseif action~='update' then self:expect('TABLE') end
  result.name=self:qualified_name()
  if not result.name then return end
  local function names()
    local ids={}
    repeat ids[#ids+1]=self:name() until not self:accept(',')
    return ids
  end
  if action=='drop' then
    result.tables={result.name}
    while self:accept(',') do result.tables[#result.tables+1]=self:qualified_name() end
  elseif action=='alter' then
    if self:is('ADD') or self:is('MODIFY') then
      result.action=self:take().upper:lower()
      result.fields={}
      repeat
        local field={name=self:name()}
        if result.action=='modify' and self:accept('LENGTH') then
          self:expect('=')
          field.length=tonumber(self:take().raw)
          if not field.length then self:diag('PAR-305','Expected column length') end
        else field.datatype=self:name() end
        if field.datatype and self:accept('(') then
          field.length=tonumber(self:take().raw)
          if not field.length then self:diag('PAR-305','Expected column length') end
          self:expect(')')
        end
        result.fields[#result.fields+1]=field
      until not self:accept(',')
    elseif self:accept('DROP') then result.action='drop_columns';result.columns=names()
    elseif self:accept('RENAME') then
      result.action='rename_columns'
      result.changes={}
      repeat
        local old=self:name()
        self:expect('=')
        result.changes[#result.changes+1]={old=old,new=self:name()}
      until not self:accept(',')
    else self:diag('PAR-305','Expected ALTER TABLE ADD, MODIFY, DROP or RENAME') end
  elseif action=='insert' then
    if self:accept('(') then result.columns=names();self:expect(')') end
    if self:is('SELECT') then result.query=self:select()
    elseif self:is('VALUES') then
      result.rows={}
      repeat
        self:accept('VALUES')
        self:expect('(')
        local row={}
        repeat row[#row+1]=self:expression() until not self:accept(',')
        self:expect(')')
        result.rows[#result.rows+1]=row
      until not self:is('VALUES') and not self:accept(',')
    elseif self:is('SET') and not result.columns then
      result.columns,result.rows={},{ {} }
      self:take()
      repeat
        result.columns[#result.columns+1]=self:name()
        self:expect('=')
        local row=result.rows[1]
        row[#row+1]=self:expression()
      until not self:accept(',')
    else self:diag('PAR-305','Expected VALUES, SET or SELECT') end
  else
    if action=='update' then
      self:expect('SET')
      result.assignments={}
      repeat
        local name=self:name()
        self:expect('=')
        result.assignments[#result.assignments+1]={name=name,value=self:expression()}
      until not self:accept(',')
    end
    if self:accept('WHERE') then result.where=self:expression() end
  end
  return self:node('SqlMutation',op.start,self.t[self.i-1].finish,result)
end

function Parser:statement()
  local a=self:at().start
  if self:is('SELECT') then return self:select() end
  if self:is('DROP') or self:is('INSERT') or self:is('UPDATE') or self:is('DELETE') or self:is('ALTER') then
    return self:mutation()
  end
  if self:accept('CREATE') then
    if not self:accept('TABLE') then
      self.i=self.i-1;return self:unsupported('PAR-301','Only CREATE TABLE AS SELECT is supported')
    end
    local name=self:qualified_name()
    if not name then return nil end
    self:expect('AS');if not self:is('SELECT') then return self:unsupported('PAR-301','CREATE TABLE requires AS SELECT') end
    local query=self:select()
    return self:node('CreateTableAs',a,self.t[self.i-1].finish,{name=name,query=query})
  end
  return self:unsupported('PAR-301','Unsupported PROC SQL statement or pass-through SQL')
end
function Parser:proc()
  local open=self:expect('PROC');if not open then return nil end
  if not self:accept('SQL') then self:diag('PAR-106','Expected PROC SQL');return nil end
  local noprint=self:accept('NOPRINT')~=nil
  if not self:accept(';') then self:diag('PAR-107','Expected semicolon after PROC SQL');self:recover() end
  local statements,closed={},false
  while self:at().kind~='eof' do
    if self:accept('QUIT') then self:expect(';');closed=true;break end
    if self:is('RUN') and self:peek().raw==';' then
      if self.opts.spark_fidelity=='idiomatic' then
        self:take()
        self:take()
        closed=true
        break
      end
      statements[#statements+1]=self:unsupported('PAR-303','RUN does not terminate PROC SQL; use QUIT');
    elseif self:accept(';') then -- empty SQL statement
    else
      local start_i=self.i;local diag_before=#self.diagnostics;local stmt=self:statement()
      if stmt then
        local unsupported_reason=nil
        -- Examine the whole statement, including tokens after an incomplete parse;
        -- a partial SELECT must never be mistaken for a safe SQL translation.
        local depth,finish_index=0,self.i-1
        for ti=start_i,#self.t do
          local tok=self.t[ti]
          if tok.kind=='eof' then break end
          if tok.raw=='(' then depth=depth+1 elseif tok.raw==')' then depth=math.max(0,depth-1) end
          if tok.kind=='macro' then unsupported_reason='Macro-dependent PROC SQL statement' end
          if tok.upper=='CONNECTION' or tok.upper=='CONNECT' or tok.upper=='EXECUTE' or tok.upper=='DISCONNECT' then
            unsupported_reason='Explicit SQL pass-through or connection syntax is unsupported'
          end
          if tok.upper=='DICTIONARY' and self.t[ti+1] and self.t[ti+1].raw=='.' then
            unsupported_reason='Dictionary tables are unsupported'
          end
          finish_index=ti
          if depth==0 and tok.raw==';' then break end
          if depth==0 and tok.upper=='QUIT' and self.t[ti+1] and self.t[ti+1].raw==';' then finish_index=ti-1;break end
        end
        if stmt.kind~='UnsupportedSqlStatement' and not unsupported_reason and self:at().raw~=';' and not self:is('QUIT') then
          unsupported_reason='Unexpected trailing SQL tokens (unsupported syntax)'
        end
        if #self.diagnostics>diag_before and stmt.kind~='UnsupportedSqlStatement' then
          unsupported_reason=unsupported_reason or 'Incomplete or malformed SQL statement'
        end
        if unsupported_reason and stmt.kind~='UnsupportedSqlStatement' then
          self:diag('PAR-304',unsupported_reason,self.t[start_i])
          stmt=self:node('UnsupportedSqlStatement',self.t[start_i].start,self.t[finish_index].finish,
            {reason=unsupported_reason,raw=self.src:sub(self.t[start_i].start,self.t[finish_index].finish),support_level=3})
          self:recover()
        end
        statements[#statements+1]=stmt
      end
      if stmt and stmt.kind=='UnsupportedSqlStatement' then -- recovery consumed the delimiter
      elseif self:accept(';') then
      else self:diag('PAR-108','Expected SQL statement semicolon');self:recover() end
    end
  end
  if not closed then
    self:diag('PAR-109',self.opts.spark_fidelity=='idiomatic' and
      'PROC SQL is missing QUIT; or RUN;' or 'PROC SQL is missing QUIT;')
  end
  return self:node('ProcSql',open.start,self.t[self.i-1].finish,
    {statements=statements,terminated=closed,noprint=noprint})
end
function Q.parse(source,pos,opts)
  assert(type(source)=='string','source must be a string')
  local p=Parser:new(source,pos or 1,opts)
  local ast=p:proc()
  return ast,p:at().start,p.diagnostics
end
-- Public grammar entry points are source-position parser functions, each
-- returning (node, next_byte_offset, diagnostics). This deliberately avoids
-- sharing mutable LPeg capture state between invocations.
local function entry(method)
  return function(source,pos,opts)
    local p=Parser:new(source,pos or 1,opts)
    local node=p[method](p)
    return node,p:at().start,p.diagnostics
  end
end
Q.proc_sql=Q.parse
Q.sql_statement=entry('statement')
Q.select_statement=entry('select')
Q.table_ref=entry('table')
Q.join_clause=entry('join')
Q.select_item=entry('select_item')
Q.sql_expression=entry('expression')
return Q
