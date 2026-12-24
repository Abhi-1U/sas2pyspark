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

-- Validate SAS analytical options and identify the required Spark operation.
local M={}
local header={
  UNIVARIATE={NOPRINT=true,PCTLDEF='number'},
  CORR={PEARSON=true,NOMISS=true,NOPRINT=true,OUTP='dataset'},
  STDIZE={METHOD='word',ADD='number',MULT='number',REPLACE=true,REPONLY=true,VARDEF='word'},
  STANDARD={MEAN='number',STD='number',VARDEF='word',REPLACE=true},
  SURVEYSELECT={METHOD='word',SAMPSIZE='number',N='number',SAMPRATE='number',RATE='number',
    SELECTALL=true,STATS=true,SEED='number',OUTALL=true,NOPRINT=true},
  SURVEYMEANS={MEAN=true,STDERR=true,SUM=true,N=true,CLM=true,ALPHA='number'},
  TTEST={H0='number',ALPHA='number'},
  ANOVA={},
  NPAR1WAY={WILCOXON=true,CORRECT='word'}
}
local body={
  UNIVARIATE={VAR=true,OUTPUT=true}, CORR={VAR=true,WITH=true},
  STDIZE={VAR=true,BY=true}, STANDARD={VAR=true,BY=true}, SURVEYSELECT={STRATA=true},
  SURVEYMEANS={VAR=true,WEIGHT=true}, TTEST={VAR=true,CLASS=true},
  ANOVA={CLASS=true,MODEL=true}, NPAR1WAY={VAR=true,CLASS=true}
}
local function numeric(name)
  return {name=name,type={kind='numeric'}}
end
local function descriptor(name,length)
  return {name=name,type={kind='character',length=length}}
end

local aliases={STDDEV='STD',VARIANCE='VAR',MEDIAN='P50',Q1='P25',Q3='P75'}
local stats={N=true,NMISS=true,MEAN=true,STD=true,VAR=true,SUM=true,MIN=true,MAX=true,
  RANGE=true,QRANGE=true,P1=true,P5=true,P10=true,P25=true,P50=true,P75=true,P90=true,P95=true,P99=true}

function M.build(ast,ctx,api)
  local proc=ast.procedure
  local function fail(st,msg) api.reject(st or ast,'SEM-'..proc,msg) end
  if api.target and proc~='STDIZE' and proc~='STANDARD' and proc~='SURVEYSELECT' then
    fail(ast,'Unexpected OUT= in PROC '..proc..' header')
  end
  local tokens,opts,stmts=ast.header_tokens,{},{}
  local i=1
  while i<=#tokens do
    local t=tokens[i]
    local key=t.key
    local kind=header[proc][key]
    if not kind or opts[key] then fail(ast,'Unsupported or repeated '..t.raw..' option') end
    if kind==true then
      opts[key]=true
      i=i+1
    else
      if not tokens[i+1] or tokens[i+1].raw~='=' or not tokens[i+2] then fail(ast,'Expected '..key..'=value') end
      i=i+2
      if kind=='dataset' then
        opts[key],i=api.dataset(tokens,i,ast)
      elseif kind=='word' then
        opts[key]=tokens[i].key
        if not opts[key] then fail(ast,'Expected a name after '..key..'=') end
        i=i+1
      else
        local prefix=''
        if tokens[i].raw=='-' or tokens[i].raw=='+' then prefix=tokens[i].raw;i=i+1 end
        if tokens[i] and tokens[i].raw=='.' then prefix=prefix..'.';i=i+1 end
        local raw=tokens[i] and tokens[i].raw or ''
        i=i+1
        if raw:match('[eE]$') and tokens[i] and tokens[i].raw:match('^[+-]$') and tokens[i+1] then
          raw=raw..tokens[i].raw..tokens[i+1].raw
          i=i+2
        end
        local value=not raw:find('[^0-9.eE+-]') and tonumber(prefix..raw)
        if not value or math.abs(value)>=math.huge then fail(ast,'Expected a finite number for '..key) end
        opts[key]=value
      end
    end
  end
  for _,st in ipairs(ast.statements) do
    local key=st.tokens[1].key
    if not body[proc][key] or stmts[key] then fail(st,'Unsupported or repeated '..st.tokens[1].raw..' statement') end
    stmts[key]=st
  end
  local function fields(st,number_only)
    local result,used={},{}
    if not st then return result end
    for j=2,#st.tokens do
      local t=st.tokens[j]
      if not t.key then fail(st,'Expected explicit variable names') end
      local c=api.column(t,st)
      if number_only and c.type.kind~='numeric' then fail(st,'Expected numeric variable '..c.name) end
      if used[c.name] then fail(st,'Repeated analysis field '..c.name) end
      used[c.name]=true
      result[#result+1]=number_only and c.name or {c.name,c.type.kind=='character'}
    end
    if #result==0 then fail(st,'Expected at least one variable') end
    return result
  end
  local function run(fn,args,target,columns)
    if not target and opts.NOPRINT then fail(ast,'Expected a supported output dataset option') end
    if api.score then fail(ast,'SCORE= is not a '..proc..' option') end
    return {fn='stats_'..fn,args=args,target=target,columns=columns}
  end
  local function transformed()
    if not api.target then fail(ast,'Specify OUT= for '..proc) end
    return {table.unpack(api.columns)}
  end
  if proc=='SURVEYSELECT' then
    local cols=transformed()
    if opts.METHOD and opts.METHOD~='SRS' then fail(ast,'Only METHOD=SRS without replacement is supported') end
    if opts.N and opts.SAMPSIZE or opts.RATE and opts.SAMPRATE then fail(ast,'Repeated sample size or rate') end
    local size,rate=opts.SAMPSIZE or opts.N,opts.SAMPRATE or opts.RATE
    if (size~=nil)==(rate~=nil) then fail(ast,'Supply exactly one SAMPSIZE= or SAMPRATE=') end
    if size and (size%1~=0 or size<1 or size>2147483647) then fail(ast,'Expected a positive integral sample size') end
    if rate and (rate<=0 or rate>100) then fail(ast,'Expected a positive SAMPRATE= up to 100 percent') end
    if opts.SEED and (opts.SEED%1~=0 or opts.SEED<0 or opts.SEED>2147483647) then fail(ast,'Expected a nonnegative 31-bit SEED=') end
    opts.SAMPSIZE=size
    opts.SAMPRATE=rate and (rate>1 and rate/100 or rate)
    if opts.OUTALL then cols[#cols+1]=numeric('Selected') end
    if opts.STATS then
      cols[#cols+1]=numeric('SelectionProb')
      cols[#cols+1]=numeric('SamplingWeight')
    end
    api.warn(ast,'SAS-SAMPLE-RNG','Simple random sampling uses Spark random priorities. SAS seeds and changes in partitioning can produce different rows.')
    return run('srs',{fields(stmts.STRATA),opts},api.target,cols)
  end
  local classes=fields(stmts.CLASS)
  if #classes>1 then fail(stmts.CLASS,'Use exactly one CLASS variable') end
  if proc=='ANOVA' or proc=='NPAR1WAY' then
    if #classes==0 then fail(ast,'A CLASS statement is required') end
  end
  if proc=='ANOVA' then
    local st=stmts.MODEL
    local ts=st and st.tokens or {}
    if #ts<4 or ts[#ts-1].raw~='=' or api.column(ts[#ts],st).name~=classes[1][1] then
      fail(st,'Expected a one-way MODEL response = class_variable')
    end
    return run('anova',{fields({tokens={table.unpack(ts,1,#ts-2)},span=st.span},true),classes[1]})
  end
  local by,weight=fields(stmts.BY),fields(stmts.WEIGHT,true)
  local other=fields(stmts.WITH,true)
  if #weight>1 then fail(stmts.WEIGHT,'Expected a single WEIGHT variable') end
  local excluded={}
  for _,group in ipairs{by,classes} do for _,key in ipairs(group) do excluded[key[1]]=true end end
  if weight[1] then excluded[weight[1]]=true end
  for _,name in ipairs(other) do excluded[name]=true end
  local names=fields(stmts.VAR,true)
  if not stmts.VAR then
    for _,c in ipairs(api.columns) do
      if c.type.kind=='numeric' and not excluded[c.name] then names[#names+1]=c.name end
    end
  end
  if #names==0 then fail(ast,'No numeric analysis variables available') end
  if proc=='UNIVARIATE' then
    if opts.PCTLDEF and opts.PCTLDEF~=5 then fail(ast,'UNIVARIATE requires PCTLDEF=5') end
    local st=stmts.OUTPUT
    local outputs,columns,target={},{},nil
    if st then
      local ts=st.tokens
      if not ts[2] or ts[2].key~='OUT' or not ts[3] or ts[3].raw~='=' then fail(st,'Expected OUTPUT OUT=') end
      local j
      target,j=api.dataset(ts,4,st)
      while j<=#ts do
        local stat=aliases[ts[j].key] or ts[j].key
        if not stats[stat] or not ts[j+1] or ts[j+1].raw~='=' then fail(st,'Expected supported statistic followed by =') end
        j=j+2
        for k=1,#names do
          if not ts[j] or not ts[j].key or ts[j+1] and ts[j+1].raw=='=' then fail(st,'Supply one name per analysis variable') end
          local name=ctx.options.preserve_source_names and ts[j].raw or ts[j].raw:lower()
          outputs[#outputs+1]={k-1,stat,name}
          columns[#columns+1]=numeric(name)
          j=j+1
        end
      end
      if #outputs==0 then fail(st,'Specify at least one OUTPUT statistic') end
    end
    return run('univariate',{names,outputs},target,columns)
  elseif proc=='CORR' then
    if #names*(#other>0 and #other or #names)>1024 then fail(ast,'Use at most 1024 correlation pairs per step') end
    local cols
    if opts.OUTP then
      if #other>0 then fail(stmts.WITH,'Use VAR alone for OUTP= matrices') end
      cols={descriptor('_TYPE_',8),descriptor('_NAME_',32)}
      for _,name in ipairs(names) do cols[#cols+1]=numeric(name) end
    end
    return run('corr',{names,other,opts.NOMISS or false,opts.OUTP~=nil},opts.OUTP,cols)
  elseif proc=='STANDARD' or proc=='STDIZE' then
    local method=proc=='STANDARD' and 'STANDARD' or opts.METHOD or 'STD'
    if proc=='STDIZE' and not ({STD=true,MEAN=true,MEDIAN=true,RANGE=true})[method] then
      fail(ast,'Expected METHOD=STD, MEAN, MEDIAN or RANGE')
    end
    if opts.STD and opts.STD<0 then fail(ast,'Expected a nonnegative standard deviation') end
    if opts.REPONLY and (opts.REPLACE or opts.ADD or opts.MULT) then fail(ast,'Use REPONLY without REPLACE, ADD or MULT') end
    opts.VARDEF=opts.VARDEF or 'DF'
    if opts.VARDEF~='DF' and opts.VARDEF~='N' then fail(ast,'Expected VARDEF=DF or N') end
    for _,name in ipairs(names) do if excluded[name] then fail(stmts.VAR,'BY variables cannot be standardized') end end
    return run('standardize',{names,by,method,opts},api.target,transformed())
  end
  if opts.ALPHA and not (opts.ALPHA>0 and opts.ALPHA<1) then fail(ast,'ALPHA must be between 0 and 1') end
  if proc=='SURVEYMEANS' then
    return run('surveymeans',{names,weight[1] or false,opts.ALPHA or .05})
  elseif proc=='TTEST' then
    return run('ttest',{names,classes[1] or false,opts.H0 or 0,opts.ALPHA or .05})
  end
  if not opts.WILCOXON then fail(ast,'Specify WILCOXON for rank-based tests') end
  if opts.CORRECT and opts.CORRECT~='NO' and opts.CORRECT~='YES' then fail(ast,'Expected CORRECT=YES or NO') end
  api.warn(ast,'SAS-NPAR-ORDER','For two equal-size samples, Spark uses the lowest class as the Wilcoxon reference. This can reverse the sign of Z without changing its two-sided probability.')
  return run('npar1way',{names,classes[1],opts.CORRECT~='NO'})
end
return M
