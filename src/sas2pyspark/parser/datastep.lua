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

--- Enclosing syntax parser for Base SAS DATA steps.
--- @module sas2pyspark.parser.datastep
---
--- Nodes are source-faithful tables. Semantic interpretation of PDV, options,
--- concatenation, MERGE, and automatic OUTPUT belongs to later passes.
local lpeg = require('lpeg')
local P, R, S = lpeg.P, lpeg.R, lpeg.S

local D = {}
local ident = (R('az', 'AZ') + P('_')) * (R('az', 'AZ', '09') + P('_'))^0
local name_pat = lpeg.C(ident) * lpeg.Cp()
local number_pat = lpeg.C((R('09') + P('.'))^1) * lpeg.Cp()
local WORD = { DATA=true, RUN=true, QUIT=true, PROC=true }

local span = require('sas2pyspark.lexer.span').at

local function diagnostic(ctx, code, message, a, b, severity)
  ctx.diagnostics[#ctx.diagnostics + 1] = {
    code=code, severity=severity or 'error', message=message,
    span=span(ctx.source, a, b or a), notes={}, hints={}
  }
end
local function make_ctx(source, opts)
  return { source=source, opts=opts or {}, diagnostics={} }
end
local function node(ctx, kind, a, b, extra)
  extra = extra or {}
  extra.kind = kind
  extra.span = span(ctx.source, a, b)
  return extra
end
local function trivia(s, p)
  local n = #s
  while p <= n do
    local c = s:sub(p,p)
    if c:match('%s') then p=p+1
    elseif s:sub(p,p+1) == '/*' then
      local q=s:find('*/',p+2,true)
      if not q then return n+1 end
      p=q+2
    elseif s:sub(p,p+1) == '//' then -- not valid SAS comments; do not skip
      break
    elseif c == '*' and (p == 1 or s:sub(p-1,p-1):match('[;%s]')) then
      -- SAS *comment; is a statement, not trivia: leave it for statement parser.
      break
    else break end
  end
  return p
end
local function quoted(s, p)
  local mark=s:sub(p,p)
  if mark ~= '"' and mark ~= "'" then return nil end
  local q=p+1
  while q<=#s do
    if s:sub(q,q)==mark then
      if s:sub(q+1,q+1)==mark then q=q+2
      else return s:sub(p,q), q+1 end
    else q=q+1 end
  end
  return nil
end
local function token(s, p)
  p=trivia(s,p)
  if p>#s then return nil,p,p end
  local c=s:sub(p,p)
  local q,nxt=quoted(s,p)
  if q then
    if s:sub(nxt,nxt):lower()=='n' then
      return {type='identifier', raw=s:sub(p,nxt), value=q:sub(2,-2):gsub(c..c,c), quoted=true},p,nxt+1
    end
    return {type='string',raw=q,value=q},p,nxt
  end
  if c=='"' or c=="'" then return {type='invalid',raw=s:sub(p)},p,#s+1 end
  local w,last=lpeg.match(name_pat,s,p)
  if w then return {type='word',raw=w,value=w:lower()},p,last end
  local num,np=lpeg.match(number_pat,s,p)
  if num then return {type='number',raw=num,value=num},p,np end
  return {type='symbol',raw=c,value=c},p,p+1
end
local function accept(s,p,w)
  local t,a,b=token(s,p)
  if t and t.raw:lower()==w:lower() then return b,a end
  return nil
end
local function identifier(s,p)
  local t,a,b=token(s,p)
  if t and (t.type=='word' or t.type=='identifier') then
    return { key=t.value:lower(), raw=t.raw, quoted=t.quoted or false },a,b
  end
end
local function raw_balanced(s,p,opening,closing)
  local depth=0
  local start=p
  while p<=#s do
    local c=s:sub(p,p)
    if c=="'" or c=='"' then
      local _,q=quoted(s,p)
      if not q then return nil,#s+1 end
      p=q
    elseif s:sub(p,p+1)=='/*' then
      local q=s:find('*/',p+2,true)
      if not q then return nil,#s+1 end
      p=q+2
    elseif c==opening then depth=depth+1; p=p+1
    elseif c==closing then
      depth=depth-1; p=p+1
      if depth==0 then return s:sub(start+1,p-2),p end
    else p=p+1 end
  end
  return nil,p
end
local function variable_items(ctx, a, b)
  local result, p={},a
  while p<b do
    local id,st,np=identifier(ctx.source,p)
    if not id or st>=b then
      p=trivia(ctx.source,p)
      if p>=b then break end
      local t,_,q=token(ctx.source,p)
      if not t or q<=p then break end
      result[#result+1]=node(ctx,'RawOptionToken',p,q,{raw=ctx.source:sub(p,q-1)})
      p=q
    else
      result[#result+1]=node(ctx,'VariableRef',st,np,{name=id})
      p=np
    end
  end
  return result
end
local function option_value(ctx, key, a, b)
  local s=ctx.source
  local left=trivia(s,a)
  local text=s:sub(left,b-1)
  if (key=='keep' or key=='drop') then
    return {kind='VariableList',items=variable_items(ctx,left,b),raw=text}
  elseif key=='rename' then
    local pairs, p={},left
    local wrapped=s:sub(p,p)=='('
    if wrapped then p=p+1 end
    while p<b do
      local old,st,q=identifier(s,p)
      if not old or st>=b then break end
      local eq=accept(s,q,'=')
      if not eq then break end
      local new,_,nq=identifier(s,eq)
      if not new then break end
      pairs[#pairs+1]={from=old,to=new,span=span(s,st,nq)}
      p=nq
    end
    p=trivia(s,p)
    local closed=not wrapped or p<b and s:sub(p,p)==')'
    if wrapped and closed then p=trivia(s,p+1) end
    return {kind='RenamePairs',pairs=pairs,raw=text,complete=closed and p>=b}
  elseif key=='in' or key=='end' then
    local id=identifier(s,left)
    return {kind='ControlVariable',name=id,raw=text}
  end
  if key=='where' then
    local expression,_,issues=require('sas2pyspark.parser.expressions').parse(s,left,{stop_pos=b,yearcutoff=ctx.opts.yearcutoff,where=true})
    for _,issue in ipairs(issues) do ctx.diagnostics[#ctx.diagnostics+1]=issue end
    return {kind='WhereOptionValue',expression=expression,raw=text}
  end
  -- FIRSTOBS, OBS and future options remain syntax-preserving text.
  return {kind='RawOptionValue',raw=text}
end
local function parse_options(ctx,p)
  local s=ctx.source
  local open=accept(s,p,'(')
  if not open then return {},p end
  local opts={}
  p=open
  while p<=#s do
    local close=accept(s,p,')')
    if close then return opts,close end
    local key,st,kend=identifier(s,p)
    if not key then
      diagnostic(ctx,'PAR-104','Expected dataset option name',p,p+1)
      local inner,np=raw_balanced(s,trivia(s,p-1),'(',')')
      return opts,np or #s+1
    end
    local eq=accept(s,kend,'=')
    if not eq then
      diagnostic(ctx,'PAR-105','Expected = after dataset option',kend,kend+1)
      return opts,kend
    end
    local start=trivia(s,eq)
    local q=start
    local depth=0
    while q<=#s do
      local c=s:sub(q,q)
      if c=="'" or c=='"' then
        local _,nq=quoted(s,q)
        q=nq or #s+1
      elseif s:sub(q,q+1)=='/*' then
        local e=s:find('*/',q+2,true)
        q=e and e+2 or #s+1
      elseif c=='(' then depth=depth+1; q=q+1
      elseif c==')' then
        if depth==0 then break end
        depth=depth-1; q=q+1
      elseif depth==0 and c:match('%s') then
        local nt=token(s,q)
        -- recognize only whitespace followed by option-name= as an option boundary
        local rest=s:sub(q)
        if rest:match('^%s+[%a_][%w_]*%s*=') then break end
        q=q+1
      else q=q+1 end
    end
    local finish=q
    opts[#opts+1]=node(ctx,'DatasetOption',st,finish,{
      name=key, value=option_value(ctx,key.key,start,finish),
      raw=s:sub(st,finish-1)
    })
    p=finish
  end
  diagnostic(ctx,'PAR-106','Unclosed dataset options',p,p)
  return opts,p
end
local function dataset_ref(ctx,p)
  local s=ctx.source
  local first,st,q=identifier(s,p)
  if not first then return nil,p end
  local names={first}
  local dot=accept(s,q,'.')
  if dot then
    local second,_,e=identifier(s,dot)
    if second then names[#names+1]=second; q=e end
  end
  local options,np=parse_options(ctx,q)
  return node(ctx,'DatasetRef',st,np,{name=names[#names],parts=names,
    options=options, raw=s:sub(st,np-1)}),np
end

function D.parse_dataset_ref(source, position, opts)
  local ctx=make_ctx(source,opts)
  local ref,after=dataset_ref(ctx,position)
  return ref,after,ctx.diagnostics
end

local function refs_until(ctx,p)
  local s=ctx.source
  local refs={}
  while true do
    local t,st=token(s,p)
    if not t or t.raw==';' then break end
    -- SET statement-level END=/NOBS=/POINT=/IN= are not dataset names.
    local ctrl,_,after_ctrl=identifier(s,p)
    if ctrl and (ctrl.key=='end' or ctrl.key=='in' or ctrl.key=='nobs' or ctrl.key=='point')
        and accept(s,after_ctrl,'=') then break end
    local ref,q=dataset_ref(ctx,p)
    if not ref or q<=p then break end
    refs[#refs+1]=ref
    p=q
  end
  return refs,p
end
local function scan_semicolon(s,p)
  local depth=0
  while p<=#s do
    local c=s:sub(p,p)
    if c=="'" or c=='"' then
      local _,q=quoted(s,p)
      p=q or #s+1
    elseif s:sub(p,p+1)=='/*' then
      local q=s:find('*/',p+2,true)
      p=q and q+2 or #s+1
    elseif c=='(' then depth=depth+1; p=p+1
    elseif c==')' then depth=math.max(0,depth-1); p=p+1
    elseif c==';' and depth==0 then return p+1
    else p=p+1 end
  end
  return #s+1
end
local function statement_source(ctx,p)
  local s=ctx.source
  local endpos=scan_semicolon(s,p)
  if endpos>#s+1 or s:sub(endpos-1,endpos-1)~=';' then
    diagnostic(ctx,'PAR-201','Statement missing terminating semicolon',p,endpos)
  end
  return s:sub(p,endpos-1),endpos
end
local function input_statement(ctx,p,keyword)
  local s=ctx.source
  local begin=trivia(s,p)
  local q=assert(accept(s,begin,keyword))
  local refs,stop=refs_until(ctx,q)
  if #refs==0 then diagnostic(ctx,'PAR-107',keyword..' requires at least one input dataset',begin,stop) end
  local controls={}
  while true do
    local id,st,np=identifier(s,stop)
    if not id or (id.key~='end' and id.key~='in' and id.key~='nobs' and id.key~='point') then break end
    local eq=accept(s,np,'=')
    local v,ep
    if eq then local _, finish; v,_,finish=identifier(s,eq); ep=finish end
    if not v then break end
    controls[#controls+1]=node(ctx,'InputControlOption',st,ep,{name=id,value=v})
    stop=ep
  end
  local endpos=accept(s,stop,';')
  if not endpos then
    diagnostic(ctx,'PAR-108','Expected ; after '..keyword..' statement',stop,stop+1)
    endpos=scan_semicolon(s,stop)
  end
  return node(ctx,keyword=='set' and 'SetStatement' or 'MergeStatement',begin,endpos,
    {inputs=refs,controls=controls,raw=s:sub(begin,endpos-1)}),endpos
end
local function datalines(ctx,p)
  local s=ctx.source
  local begin=trivia(s,p)
  local key,_,q=token(s,begin)
  local headerend=accept(s,q,';')
  if not headerend then
    diagnostic(ctx,'PAR-301','DATALINES/CARDS header requires ;',q,q+1)
    headerend=scan_semicolon(s,q)
  end
  local four=(key.value=='datalines4' or key.value=='cards4')
  local delimiter=four and ';;;;' or ';'
  -- Terminating delimiter is a complete physical line (optional spaces).
  local line_start=headerend
  if s:sub(line_start,line_start)=='\r' then line_start=line_start+1 end
  if s:sub(line_start,line_start)=='\n' then line_start=line_start+1 end
  local raw_start=line_start
  local cursor=line_start
  local raw_end=#s+1
  local finish=#s+1
  local terminated=false
  while cursor<=#s do
    local newline=s:find('\n',cursor,true)
    local line_end=newline and newline-1 or #s
    local line=s:sub(cursor,line_end):gsub('\r$','')
    if line:match('^%s*'..delimiter..'%s*$') then
      raw_end=cursor
      finish=newline and newline+1 or #s+1
      terminated=true
      break
    end
    cursor=newline and newline+1 or #s+1
  end
  if not terminated then diagnostic(ctx,'PAR-302','Unterminated raw DATALINES/CARDS region',begin,#s+1) end
  local raw=node(ctx,'RawDataRegion',raw_start,raw_end,{raw=s:sub(raw_start,raw_end-1),
    delimiter=delimiter, terminated=terminated, header_span=span(s,begin,headerend)})
  return node(ctx,'RawDataStatement',begin,finish,{keyword=key.value,region=raw}),finish,raw
end
local function delegated_statement(ctx,p)
  local s=ctx.source
  local src,endpos=statement_source(ctx,p)
  local callback=ctx.opts.statement_parser
  if not callback then
    local ok,mod=pcall(require,'sas2pyspark.parser.statements')
    if ok then callback=mod.parse_statement or mod.parse end
  end
  if callback then
    local options=ctx.opts
    local first=token(s,p)
    if first and first.value~='if' and first.value~='do' and first.value~='select' and not ctx.opts.statement_parser then
      -- Simple statements need no lookahead past the terminating semicolon.
      options=setmetatable({statement_end=endpos},{__index=ctx.opts})
    end
    local ok,parsed,np,diags=pcall(callback,s,p,options)
    if ok then
      if type(diags)=='table' then
        for _,d in ipairs(diags) do ctx.diagnostics[#ctx.diagnostics+1]=d end
      end
      if parsed and type(np)=='number' and np>p and np<=#s+1 then
        return parsed,np
      end
    else
      diagnostic(ctx,'PAR-203','Statement parser raised an error: '..tostring(parsed),p,endpos)
    end
  end
  -- A raw placeholder is never treated as a successfully parsed/translated statement.
  diagnostic(ctx,'PAR-202','Statement syntax is unavailable or malformed; preserved as raw',p,endpos)
  return node(ctx,'UnsupportedStatement',p,endpos,{raw=src}),endpos
end
local function starts_keyword(s,p,word)
  local t,_,q=token(s,p)
  return t and t.type=='word' and t.value==word, q
end
local function parse_step(source,pos,opts)
  local ctx=make_ctx(source,opts)
  pos=pos or 1
  local begin=trivia(source,pos)
  local yes,q=starts_keyword(source,begin,'data')
  if not yes then
    diagnostic(ctx,'PAR-001','Expected DATA statement',begin,begin+1)
    return nil,pos,ctx.diagnostics
  end
  local outputs,stop=refs_until(ctx,q)
  local special=token(source,q)
  if #outputs==0 and not (special and special.value=='_null_') then
    diagnostic(ctx,'PAR-002','DATA requires an output dataset or _NULL_',q,stop)
  end
  local head_end=accept(source,stop,';')
  if not head_end then
    diagnostic(ctx,'PAR-003','DATA header requires ;',stop,stop+1)
    head_end=scan_semicolon(source,stop)
  end
  local statements,raw_regions={},{}
  local run_span=nil
  local p=head_end
  local terminated=false
  local guard=0
  while p<=#source do
    guard=guard+1
    if guard>#source+1 then break end
    p=trivia(source,p)
    if p>#source then break end
    local t=token(source,p)
    if t and t.type=='word' and t.value=='run' then
      local _,after=starts_keyword(source,p,'run')
      local finish=accept(source,after,';')
      if finish then
        run_span=span(source,p,finish)
        p=finish
        terminated=true
        break
      end
    end
    -- A new top-level DATA/PROC boundary may indicate omitted RUN.
    if t and t.type=='word' and (t.value=='data' or t.value=='proc') then
      diagnostic(ctx,'PAR-004','Missing RUN; before next step',p,p+1)
      break
    end
    local parsed,np,raw
    if source:sub(p,p)=='*' then
      local semi=source:find(';',p+1,true)
      np=semi and semi+1 or #source+1
      parsed=node(ctx,'CommentStatement',p,np,{raw=source:sub(p,np-1)})
    elseif t and t.type=='word' and t.value=='set' then
      parsed,np=input_statement(ctx,p,'set')
    elseif t and t.type=='word' and t.value=='merge' then
      parsed,np=input_statement(ctx,p,'merge')
    elseif t and t.type=='word' and (t.value=='datalines' or t.value=='cards' or
        t.value=='datalines4' or t.value=='cards4') then
      parsed,np,raw=datalines(ctx,p)
    else
      parsed,np=delegated_statement(ctx,p)
    end
    statements[#statements+1]=parsed
    if raw then raw_regions[#raw_regions+1]=raw end
    if np<=p then
      diagnostic(ctx,'PAR-204','Parser did not advance',p,p+1)
      p=p+1
    else p=np end
  end
  if not terminated then diagnostic(ctx,'PAR-005','DATA step missing RUN; terminator',p,p) end
  local result=node(ctx,'DataStep',begin,p,{
    outputs=outputs, statements=statements, header_span=span(source,begin,head_end),
    run_span=run_span, terminated=terminated,
    has_raw_data=#raw_regions>0, raw_data_regions=raw_regions,
    explicit_output_occurrences={},
  })
  -- Record OUTPUT tokens even inside nested IF/THEN statements. These are
  -- syntactic candidates, not proof of executable OUTPUT; semantic analysis
  -- must distinguish variables named OUTPUT and control-flow reachability.
  for i,st in ipairs(statements) do
    if st.kind~='RawDataStatement' then
      local a=st.span and st.span.start_offset or nil
      local b=st.span and st.span.end_offset or nil
      local candidate=false
      if a and b then
        local cursor=a
        while cursor<b do
          local tok,_,following=token(source,cursor)
          if not tok or following<=cursor then break end
          if tok.type=='word' and tok.value=='output' then candidate=true end
          cursor=following
        end
      elseif st.kind=='OutputStatement' then candidate=true end
      if candidate then result.explicit_output_occurrences[#result.explicit_output_occurrences+1]=i end
    end
  end
  return result,p,ctx.diagnostics
end

D.parse=parse_step
D.data_step=parse_step
D.dataset_ref=function(source,pos,opts)
  local ctx=make_ctx(source,opts)
  local parsed,np=dataset_ref(ctx,pos or 1)
  return parsed,np,ctx.diagnostics
end
D.dataset_options=function(source,pos,opts)
  local ctx=make_ctx(source,opts)
  local parsed,np=parse_options(ctx,pos or 1)
  return parsed,np,ctx.diagnostics
end
D.set_statement=function(source,pos,opts)
  local ctx=make_ctx(source,opts)
  local parsed,np=input_statement(ctx,pos or 1,'set')
  return parsed,np,ctx.diagnostics
end
D.merge_statement=function(source,pos,opts)
  local ctx=make_ctx(source,opts)
  local parsed,np=input_statement(ctx,pos or 1,'merge')
  return parsed,np,ctx.diagnostics
end
return D
