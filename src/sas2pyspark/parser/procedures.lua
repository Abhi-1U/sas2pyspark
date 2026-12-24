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

--- Syntax-only PROC-step parser.  No PROC option is asserted SQL-equivalent here.
--- Offsets are 1-based, half-open [start_offset, end_offset).
local lpeg = require('lpeg')
local P, R, S, C = lpeg.P, lpeg.R, lpeg.S, lpeg.C
local M = {}
local datastep = require('sas2pyspark.parser.datastep')
local statements = require('sas2pyspark.parser.statements')
local ident = C((R('az', 'AZ') + P('_')) * (R('az', 'AZ', '09') + P('_'))^0)
local function word_at(s, p) return lpeg.match(ident, s, p) end
local function upper(s) return string.upper(s or '') end
local function trim(s) return (s:gsub('^%s+', ''):gsub('%s+$', '')) end

local span = require('sas2pyspark.lexer.span').at

local function node(kind, s, a, b, fields)
  fields = fields or {}
  fields.kind, fields.span, fields.raw = kind, span(s, a, b), s:sub(a, b-1)
  return fields
end
local function diag(code, message, s, a, b, severity)
  return {code=code, severity=severity or 'warning', message=message,
          span=span(s, a, b), notes={}, hints={}}
end

-- SAS block comments, *...; comments and quoted strings must not terminate a step.
-- Statement comments (*) are recognized only at the beginning of a statement.
local function skip_space(s, p)
  while p <= #s do
    local c, two = s:sub(p,p), s:sub(p,p+1)
    if c:match('%s') then p=p+1
    elseif two == '/*' then
      local close=s:find('*/',p+2,true)
      p=close and close+2 or #s+1
    else break end
  end
  return p
end
local function scan_stmt(s, start)
  local p, n, quote, block = start, #s, nil, false
  local beginning = true
  while p <= n do
    local c, two = s:sub(p,p), s:sub(p,p+1)
    if quote then
      if c == quote then
        if s:sub(p+1,p+1) == quote then p=p+2 else quote=nil; p=p+1 end
      else p=p+1 end
    elseif block then
      if two == '*/' then block=false; p=p+2 else p=p+1 end
    elseif two == '/*' then block=true; p=p+2
    elseif c == "'" or c == '"' then quote=c; beginning=false; p=p+1
    elseif c == '*' and beginning then
      -- SAS comment statement; its semicolon belongs to the comment.
      local q = s:find(';', p+1, true)
      return q and q+1 or n+1, q ~= nil
    elseif c == ';' then return p+1, true
    else
      if not c:match('%s') then beginning=false end
      p=p+1
    end
  end
  return n+1, false
end
local function first_word(s, a, b)
  a = skip_space(s,a)
  if a >= b then return nil end
  return word_at(s,a)
end
local function tokenize(s, a, b)
  local tokens, p = {}, a
  while p < b do
    p = skip_space(s,p)
    if p >= b then break end
    local start, c = p, s:sub(p,p)
    if c == "'" or c == '"' then
      p=p+1
      while p < b do
        if s:sub(p,p) == c then
          if s:sub(p+1,p+1) == c then p=p+2
          else p=p+1; break end
        else p=p+1 end
      end
      if upper(s:sub(p,p)) == 'N' and not (s:sub(p+1,p+1):match('[%w_]')) then p=p+1 end
      tokens[#tokens+1]={type='literal',raw=s:sub(start,p-1),start=start,finish=p}
    else
      local w = word_at(s,p)
      if w then
        p=p+#w
        tokens[#tokens+1]={type='word',raw=w,key=upper(w),start=start,finish=p}
      elseif c:match('%d') then
        while p < b and s:sub(p,p):match('[%w_.]') do p=p+1 end
        tokens[#tokens+1]={type='number',raw=s:sub(start,p-1),start=start,finish=p}
      else
        p=p+1
        tokens[#tokens+1]={type='symbol',raw=c,start=start,finish=p}
      end
    end
  end
  return tokens
end
local function tokvalue(t) return t and (t.key or upper(t.raw)) end
local function identifier(t)
  if not t then return nil end
  local raw=t.raw
  return {key=upper(raw), raw=raw, quoted=t.type=='literal' and upper(raw:sub(-1))=='N'}
end
local function list_items(s, toks, a, b)
  local out={}
  for i=a,b do
    local t=toks[i]
    if t and (t.type=='word' or t.type=='literal' or t.type=='number') then
      out[#out+1]=node('Identifier',s,t.start,t.finish,{identifier=identifier(t)})
    end
  end
  return out
end
local summary_header = {DATA='value',NOPRINT='flag',PRINT='flag',MISSING='flag',NWAY='flag',
  MAXDEC='value',FW='value',ALPHA='value',EXCLNPWGT='flag',VARDEF='value',
  QMETHOD='value',QNTLDEF='value',PCTLDEF='value'}
local summary_output = {OUT='value',AUTONAME='flag'}
for name in ('N NMISS SUM SUMWGT MEAN MIN MAX RANGE STD STDDEV VAR MEDIAN Q1 Q3 QRANGE P1 P5 P10 P25 P50 P75 P90 P95 P99'):gmatch('%S+') do
  summary_header[name]='flag'
  summary_output[name]='value'
end
-- Analytical procedures have their own statement grammars. Keep their
-- original tokens and spans for the corresponding semantic planner.
local analytical={}
for module,names in pairs{
  reporting='PRINT REPORT TABULATE SGPLOT SGPANEL GCHART',
  statistics='UNIVARIATE CORR STDIZE STANDARD SURVEYSELECT SURVEYMEANS TTEST NPAR1WAY ANOVA',
  models='REG LOGISTIC GLM GENMOD MIXED PHREG LIFETEST SCORE CLUSTER PRINCOMP',
  forecast='TIMESERIES ARIMA ESM EXPAND'
} do
  for name in names:gmatch('%S+') do analytical[name]=module end
end
local HEADER = {
  CONTENTS={DATA='value',OUT='value',VARNUM='flag',NOPRINT='flag',SHORT='flag'},
  COMPARE={BASE='value',COMPARE='value',COMP='value',OUT='value',OUTBASE='flag',OUTCOMP='flag',
    OUTDIF='flag',OUTPERCENT='flag',OUTNOEQUAL='flag',OUTALL='flag',NOPRINT='flag',METHOD='value',CRITERION='value'},
  RANK={DATA='value',OUT='value',GROUPS='value',TIES='value',DESCENDING='flag',
    PERCENT='flag',FRACTION='flag',NPLUS1='flag'},
  SORT={DATA='value',OUT='value',NODUPKEY='flag',NODUP='flag',NODUPRECS='flag',EQUALS='flag',NOEQUALS='flag',TAGSORT='flag',DUPOUT='value'},
  MEANS=summary_header, SUMMARY=summary_header,
  FREQ={DATA='value',ORDER='value',NOPRINT='flag',NLEVELS='flag',MISSING='flag'},
  TRANSPOSE={DATA='value',OUT='value',PREFIX='value',SUFFIX='value',NAME='value',LABEL='value',DELIMITER='value',LET='flag'},
  DELETE={}, DATASETS={},
  EXPORT={DATA='value',OUTFILE='value',DBMS='value',REPLACE='flag',LABEL='flag'},
  APPEND={BASE='value',DATA='value',FORCE='flag'},
  FORMAT={},
}
local BODY = {
  CONTENTS={},COMPARE={ID=true,VAR=true,WITH=true,BY=true},
  RANK={BY=true,VAR=true,RANKS=true},
  SORT={BY=true,WHERE=true},
  MEANS={CLASS=true,VAR=true,BY=true,WEIGHT=true,OUTPUT=true,WAYS=true,TYPES=true,ID=true,FREQ=true,WHERE=true},
  SUMMARY={CLASS=true,VAR=true,BY=true,WEIGHT=true,OUTPUT=true,WAYS=true,TYPES=true,ID=true,FREQ=true,WHERE=true},
  FREQ={TABLES=true,TABLE=true,BY=true,WEIGHT=true,OUTPUT=true,WHERE=true,EXACT=true},
  TRANSPOSE={BY=true,ID=true,VAR=true,IDLABEL=true,COPY=true,WHERE=true},
  DELETE={}, DATASETS={DELETE=true,CHANGE=true},
  EXPORT={PUTNAMES=true,SHEET=true,DELIMITER=true},
  APPEND={},
  FORMAT={VALUE=true,INVALUE=true},
}
local function parse_options(s, toks, from, to, spec, diagnostics, context)
  local out, i = {}, from
  while i <= to do
    local t=toks[i]
    if not t or t.raw==',' then i=i+1
    else
      local k=tokvalue(t)
      local mode=spec and spec[k]
      local j=i+1
      local dataset,variables
      if spec==summary_output and mode=='value' and k~='OUT' and j<=to and toks[j].raw=='(' then
        local start=j
        j=j+1
        local explicit=true
        while j<=to and toks[j].raw~=')' do
          if toks[j].type~='word' and not identifier(toks[j]).quoted then explicit=false end
          j=j+1
        end
        if j<=to then
          variables=node('VariableList',s,toks[start].start,toks[j].finish,
            {items=list_items(s,toks,start+1,j-1),explicit_names=explicit})
          j=j+1
        else mode=nil end
      end
      local eq=j<=to and toks[j].raw=='='
      local first=j+1
      if eq then
        j=first
        -- One option value may be parenthesized, or consist of dot-qualified names.
        if spec==summary_output and k~='OUT' then
          -- An empty alias list (mean= sum= / autoname) is legal.
          while j<=to and toks[j].raw~=',' do
            if j<to and (toks[j+1].raw=='=' or toks[j+1].raw=='(') then break end
            j=j+1
          end
        elseif toks[j] and (k=='DATA' or k=='OUT' or k=='BASE' or k=='DUPOUT' or k=='COMPARE' or k=='COMP') then
          local ref,after,issues=datastep.parse_dataset_ref(s,toks[j].start)
          for _,issue in ipairs(issues) do diagnostics[#diagnostics+1]=issue end
          if ref then
            dataset=ref
            while j<=to and toks[j].start<after do j=j+1 end
          end
        elseif k=='CRITERION' and toks[j] then
          if toks[j].raw=='.' then j=j+1 end
          if toks[j] and toks[j].type=='number' then
            local scientific=toks[j].raw:match('[eE]$')
            j=j+1
            if scientific and toks[j] and (toks[j].raw=='-' or toks[j].raw=='+') and
                toks[j+1] and toks[j+1].type=='number' then j=j+2 end
          end
        elseif toks[j] and toks[j].raw=='(' then
          local depth=1; j=j+1
          while j<=to and depth>0 do
            if toks[j].raw=='(' then depth=depth+1
            elseif toks[j].raw==')' then depth=depth-1 end
            j=j+1
          end
        else
          if j<=to then j=j+1 end
          while j+1<=to and toks[j].raw=='.' do j=j+2 end
          if (context=='OUTPUT' and k~='OUT') then
            while j<=to and toks[j].raw~=',' and
                not (spec[tokvalue(toks[j])] and (spec[tokvalue(toks[j])]=='flag' or
                  toks[j+1] and toks[j+1].raw=='=')) do j=j+1 end
          end
        end
      end
      local last=toks[math.max(i,j-1)] or t
      local kind=mode and 'ProcOption' or 'UnsupportedProcOption'
      local value=eq and trim(s:sub(toks[first] and toks[first].start or last.finish,last.finish-1)) or nil
      local explicit_names=eq and j>first
      for index=first,j-1 do
        local item=toks[index]
        if item.type~='word' and not identifier(item).quoted then explicit_names=false end
      end
      out[#out+1]=node(kind,s,t.start,last.finish,{name=identifier(t),value=value,
        value_tokens=eq and list_items(s,toks,first,j-1) or {}, option_type=eq and 'value' or 'flag',variables=variables,
        context=context,dataset=dataset,explicit_names=explicit_names})
      if not mode or (mode=='flag' and eq) or (mode=='value' and not eq) then
        out[#out].kind='UnsupportedProcOption'
        diagnostics[#diagnostics+1]=diag('PAR-230','Unsupported or malformed '..context..' option: '..t.raw,s,t.start,last.finish)
      end
      i=math.max(j,i+1)
    end
  end
  return out
end
local function split_slash(toks)
  local depth=0
  for i,t in ipairs(toks) do
    if t.raw=='(' then depth=depth+1
    elseif t.raw==')' then depth=depth-1
    elseif t.raw=='/' and depth==0 then return i end
  end
  return #toks+1
end
local function parse_by(s,toks)
  local out, descending={},false
  for i=2,#toks do
    local t=toks[i]
    if tokvalue(t)=='DESCENDING' then descending=true
    elseif tokvalue(t)=='NOTSORTED' then
      out[#out+1]=node('ByModifier',s,t.start,t.finish,{name='NOTSORTED'})
    elseif t.type=='word' or t.type=='literal' then
      out[#out+1]=node('ByItem',s,t.start,t.finish,{name=identifier(t),descending=descending})
      descending=false
    end
  end
  return out
end
local function parse_tables(s,toks,diagnostics)
  local slash=split_slash(toks)
  local requests, cur={},{}
  local function flush()
    if #cur==0 then return end
    local raw=s:sub(cur[1].start,cur[#cur].finish-1)
    local variables, cross, explicit={},false,true
    for i,t in ipairs(cur) do
      if i%2==0 and t.raw=='*' then cross=true
      elseif i%2==1 and (t.type=='word' or identifier(t).quoted) then
        variables[#variables+1]=identifier(t)
      else explicit=false end
    end
    requests[#requests+1]=node('TableRequest',s,cur[1].start,cur[#cur].finish,
      {variables=variables,cross_tab=cross,expression_raw=raw,explicit_names=explicit and #cur%2==1})
    cur={}
  end
  for i=2,slash-1 do
    local t=toks[i]
    if t.raw==',' then flush()
    else
      -- TABLES accepts whitespace-separated requests: a b*c / ...
      -- A new identifier starts a request unless it follows a cross-tab '*'.
      local prev=cur[#cur]
      local is_name=t.type=='word' or t.type=='literal'
      local previous_ended=prev and (prev.type=='word' or prev.type=='literal')
      if is_name and previous_ended then flush() end
      cur[#cur+1]=t
    end
  end
  flush()
  local allowed={OUT='value',OUTPCT='flag',OUTCUM='flag',OUTEXPECT='flag',MISSING='flag',
    MISSPRINT='flag',NOCUM='flag',NOPERCENT='flag',NOROW='flag',NOCOL='flag',NOPRINT='flag',
    CHISQ='flag',LIST='flag',CROSSLIST='flag',SPARSE='flag',EXACT='flag'}
  local opts=parse_options(s,toks,slash+1,#toks,allowed,diagnostics,'TABLES')
  return requests,opts
end
local function statement(s,a,b,proc,diagnostics)
  local toks=tokenize(s,a,b-1)
  if #toks==0 then return nil end
  if analytical[proc] then
    if toks[1].raw=='*' then return end
    return node('ProcStatement',s,a,b,{name=identifier(toks[1]),tokens=toks,items={},options={}})
  end
  local name=tokvalue(toks[1]); local known=BODY[proc] and BODY[proc][name]
  local kind=known and 'ProcStatement' or 'UnsupportedProcStatement'
  local st=node(kind,s,a,b,{name=identifier(toks[1]),items={},options={}})
  if proc=='FORMAT' then st.format_tokens=toks end
  if proc=='DATASETS' then st.tokens=toks
  elseif proc=='EXPORT' and known then
    if #toks~=3 or toks[2].raw~='=' then
      diagnostics[#diagnostics+1]=diag('PAR-231','Expected '..name..'=value',s,a,b)
    else st.value=toks[3].raw end
  elseif name=='BY' then
    st.items=parse_by(s,toks)
    local by,_,issues=statements.by_statement(s,toks[1].start,{statement_end=b})
    st.variables,st.notsorted=by.variables,by.notsorted
    for _,issue in ipairs(issues) do diagnostics[#diagnostics+1]=issue end
  elseif name=='TABLES' or name=='TABLE' then
    st.requests,st.options=parse_tables(s,toks,diagnostics)
  elseif proc=='FREQ' and name=='OUTPUT' then
    st.options=parse_options(s,toks,2,#toks,{OUT='value',PCHI='flag',CHISQ='flag'},diagnostics,'FREQ OUTPUT')
  elseif (proc=='MEANS' or proc=='SUMMARY') and (name=='WAYS' or name=='TYPES') then
    st.tokens=toks
  elseif (proc=='MEANS' or proc=='SUMMARY') and name=='OUTPUT' then
    local slash=split_slash(toks)
    st.options=parse_options(s,toks,2,slash-1,summary_output,diagnostics,'OUTPUT')
    if slash==#toks then
      diagnostics[#diagnostics+1]=diag('PAR-230','Expected an option after /',s,toks[slash].start,toks[slash].finish,'error')
    end
    if slash<=#toks then
      for _,option in ipairs(parse_options(s,toks,slash+1,#toks,{AUTONAME='flag'},diagnostics,'OUTPUT')) do
        st.options[#st.options+1]=option
      end
    end
  elseif name=='OUTPUT' then
    st.options=parse_options(s,toks,2,#toks,{OUT='value',SUM='value',MEAN='value',MIN='value',MAX='value',N='value',NMISS='value',STD='value',VAR='value',MEDIAN='value',AUTONAME='flag',PCTSUM='value'},diagnostics,'OUTPUT')
  else
    st.items=list_items(s,toks,2,#toks)
    st.explicit_names=#st.items==#toks-1
    for i=2,#toks do
      local t=toks[i]
      if t.type~='word' and not identifier(t).quoted then st.explicit_names=false end
    end
  end
  if not known then
    diagnostics[#diagnostics+1]=diag('PAR-231','Unsupported '..proc..' statement: '..toks[1].raw,s,a,b)
  end
  return st
end

local function proc_name(s,pos)
  local p=skip_space(s,pos)
  local w=word_at(s,p)
  if upper(w)~='PROC' then return nil end
  p=skip_space(s,p+#w)
  local name=word_at(s,p)
  if not name then return nil end
  return upper(name),p,p+#name
end
local function boundary(s,p)
  local w=upper(first_word(s,p,#s+1))
  return w=='PROC' or w=='DATA'
end
local function sql_delegate(source,pos,opts)
  local parser=opts and opts.procsql_parser
  if not parser then
    local ok, mod=pcall(require,'sas2pyspark.parser.procsql')
    if ok then parser=mod end
  end
  if type(parser)=='function' then return parser(source,pos,opts) end
  if type(parser)=='table' and type(parser.parse)=='function' then
    return parser.parse(source,pos,opts)
  end
  return nil
end

local function parse(source,pos,opts)
  assert(type(source)=='string','source must be a string')
  pos,opts=pos or 1,opts or {}
  local diagnostics={}
  local name,name_start,name_end=proc_name(source,pos)
  if not name then
    diagnostics[1]=diag('PAR-200','Expected PROC and procedure name',source,pos,math.min(#source+1,pos+1),'error')
    return nil,pos,diagnostics
  end
  if name=='SQL' then
    local parsed,next_pos,ds=sql_delegate(source,pos,opts)
    if parsed then return parsed,next_pos,ds or {} end
    -- Never reinterpret PROC SQL as an unknown generic PROC.
    local h=scan_stmt(source,pos)
    local p=h
    while p<=#source do
      p=skip_space(source,p)
      if p>#source or boundary(source,p) then break end
      local q=scan_stmt(source,p)
      if upper(first_word(source,p,q))=='QUIT' then p=q;break end
      p=q
    end
    diagnostics[1]=diag('PAR-240','PROC SQL parser unavailable or declined input',source,pos,p,'error')
    return node('ProcSQLDelegationFailed',source,pos,p,{name=identifier({raw='SQL'})}),p,diagnostics
  end
  local header_end,terminated=scan_stmt(source,pos)
  local ht=tokenize(source,name_end,terminated and header_end-1 or header_end)
  local management=name=='DELETE' or name=='DATASETS'
  local options=(management or analytical[name]) and {} or parse_options(source,ht,1,#ht,HEADER[name],diagnostics,'PROC '..name)
  local supported=BODY[name]~=nil or analytical[name]~=nil
  local step=node(supported and 'ProcStep' or 'UnsupportedProcStep',source,pos,header_end,
    {name=identifier({raw=source:sub(name_start,name_end-1)}),procedure=name,
     analytical=analytical[name],header_tokens=analytical[name] and ht or nil,
     management=management and ht or nil,options=options,statements={},terminator=nil,header_span=span(source,pos,header_end),
     support_status=supported and 'unvalidated' or 'unsupported'})
  if not terminated then
    diagnostics[#diagnostics+1]=diag('PAR-201','Unterminated PROC header',source,pos,header_end,'error')
    return step,header_end,diagnostics
  end
  if analytical[name] then
    local remaining,i,depth={},1,0
    while i<=#ht do
      local t=ht[i]
      local prev=ht[i-1]
      local option=depth==0 and not (prev and prev.raw:match('^[=+%.%-]$'))
      if option and (t.key=='DATA' or t.key=='OUT' or name=='SCORE' and t.key=='SCORE') and ht[i+1] and ht[i+1].raw=='=' then
        local ref,after,issues=datastep.parse_dataset_ref(source,ht[i+2] and ht[i+2].start or header_end-1)
        for _,issue in ipairs(issues) do diagnostics[#diagnostics+1]=issue end
        if not ref then
          diagnostics[#diagnostics+1]=diag('PAR-230','Expected dataset after '..t.key..'=',source,t.start,t.finish,'error')
          break
        end
        options[#options+1]=node('ProcOption',source,t.start,after,{name=identifier(t),dataset=ref,option_type='value',value=ref.raw})
        repeat i=i+1 until not ht[i] or ht[i].start>=after
      else
        if t.raw=='(' then depth=depth+1 elseif t.raw==')' then depth=depth-1 end
        remaining[#remaining+1]=t
        i=i+1
      end
    end
    step.header_tokens=remaining
  end
  local cursor=header_end
  while cursor<=#source do
    cursor=skip_space(source,cursor)
    if cursor>#source then break end
    if boundary(source,cursor) then
      diagnostics[#diagnostics+1]=diag('PAR-202','PROC step missing RUN/QUIT before next step',source,cursor,math.min(cursor+4,#source+1))
      break
    end
    local statement_start=cursor
    local finish,complete=scan_stmt(source,cursor)
    local keyword=upper(first_word(source,cursor,finish))
    if keyword=='RUN' or keyword=='QUIT' then
      step.terminator=keyword
      cursor=finish
      if name~='DATASETS' or keyword=='QUIT' then break end
      local next_pos=skip_space(source,cursor)
      if next_pos>#source or boundary(source,next_pos) then break end
      local next_word=upper(first_word(source,next_pos,scan_stmt(source,next_pos)))
      if next_word~='DELETE' and next_word~='CHANGE' and next_word~='QUIT' then break end
    else
      if supported then
        local st=statement(source,cursor,finish,name,diagnostics)
        if st then step.statements[#step.statements+1]=st end
      else
        step.statements[#step.statements+1]=node('UnsupportedProcStatement',source,cursor,finish)
      end
      cursor=finish
    end
    if not complete then
      diagnostics[#diagnostics+1]=diag('PAR-203','Unterminated procedure statement',source,statement_start,finish,'error')
      break
    end
  end
  step.span=span(source,pos,cursor)
  step.raw=source:sub(pos,cursor-1)
  if not supported then
    diagnostics[#diagnostics+1]=diag('PAR-232','Unsupported procedure: '..name,source,pos,cursor)
  end
  return step,cursor,diagnostics
end
M.parse=parse
-- Named entry points share the same parse contract and validate dispatch.
local function entry(expected)
  return function(source,pos,opts)
    local n,p,d=parse(source,pos,opts)
    if n and n.procedure~=expected then
      d[#d+1]=diag('PAR-204','Expected PROC '..expected,source,pos or 1,p,'error')
      return nil,pos or 1,d
    end
    return n,p,d
  end
end
M.proc_step=parse
M.proc_sort=entry('SORT')
M.proc_means=entry('MEANS')
M.proc_summary=entry('SUMMARY')
M.proc_freq=entry('FREQ')
M.proc_transpose=entry('TRANSPOSE')
M.unsupported_proc=function(source,pos,opts)
  local n,p,d=parse(source,pos,opts)
  if n and n.kind~='UnsupportedProcStep' then
    d[#d+1]=diag('PAR-205','Expected unsupported PROC',source,pos or 1,p,'error')
    return nil,pos or 1,d
  end
  return n,p,d
end
return M
