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

-- Model grammars share validation of inputs, main effects and output aliases.
local symbols=require('sas2pyspark.semantic.symbols')
local M={}
local function field(name,length)
  return {name=name,type=length and {kind='character',length=length} or {kind='numeric'}}
end

function M.build(ast,ctx,api)
  local proc=ast.procedure
  local function fail(st,msg) api.reject(st,'SEM-'..proc,msg) end
  local function column(t,st,any)
    local c=api.column(t,st)
    if not any and c.type.kind~='numeric' then fail(st,'Expected numeric column '..c.name) end
    return c.name
  end
  local function names(tokens,start,st,any)
    local values,seen={},{}
    for i=start,#tokens do
      local key=column(tokens[i],st,any)
      if seen[key] then fail(st,'Repeated variable '..key) end
      seen[key]=true
      values[#values+1]=key
    end
    if #values==0 then fail(st,'Expected at least one variable') end
    return values,seen
  end
  local function options(tokens,start,st,allowed)
    local i,values=start,{}
    while i<=#tokens do
      local t=tokens[i]
      local key=t.key
      local kind=allowed[key]
      if not kind or values[key] then fail(st,'Unsupported or repeated option '..t.raw) end
      if kind=='flag' then values[key]=true; i=i+1
      else
        if not tokens[i+1] or tokens[i+1].raw~='=' or not tokens[i+2] then fail(st,'Expected '..key..'=value') end
        if kind=='dataset' then values[key],i=api.dataset(tokens,i+2,st)
        else values[key]=tokens[i+2].raw;i=i+3 end
      end
    end
    return values
  end
  local st={}
  for _,item in ipairs(ast.statements) do
    local key=item.tokens[1].key
    if not key or st[key] then fail(item,'Unsupported or repeated statement '..item.tokens[1].raw) end
    st[key]=item
  end
  local function finish(fn,args,target,cols)
    for key,item in pairs(st) do fail(item,'Unsupported '..key..' statement in PROC '..proc) end
    local modules={PHREG='survival',LIFETEST='survival',PRINCOMP='multivariate',CLUSTER='multivariate'}
    return {fn=fn,args=args,target=target,columns=cols,module=modules[proc]}
  end
  local function take(key,required)
    local item=st[key]
    if required and not item then fail(ast,'Expected '..key..' statement') end
    st[key]=nil
    return item
  end
  local function bounded(limit,units)
    api.warn(ast,'SAS-MODEL-BOUNDS',('PROC %s fits on the driver and checks a limit of %d %s.'):format(proc,limit,units))
  end
  local function no_out()
    if api.target then fail(ast,'OUT= is not supported here') end
  end
  local function raw(t) return t and t.raw end
  local function unquote(t)
    if t.type~='literal' then return t.raw end
    local q=t.raw:sub(1,1)
    return (t.raw:sub(2,-2):gsub(q..q,q))
  end

  if proc=='SCORE' or proc=='PRINCOMP' or proc=='CLUSTER' then
    local var=take('VAR')
    local variables={}
    if var then variables=names(var.tokens,2,var)
    else
      for _,c in ipairs(api.columns) do
        if c.type.kind=='numeric' then variables[#variables+1]=c.name end
      end
    end
    if #variables==0 then fail(ast,'Supply numeric VAR fields') end
    local out={table.unpack(api.columns)}
    if proc=='SCORE' then
      local hdr=options(ast.header_tokens,1,ast,{TYPE=true,PREDICT='flag',NOSTD='flag'})
      if not api.score or not api.target or not var then fail(ast,'Expected SCORE=, OUT= and VAR') end
      local kind=(hdr.TYPE or 'SCORE'):upper()
      if kind~='SCORE' and kind~='PARMS' then fail(ast,'Expected TYPE=SCORE or PARMS') end
      local cols={}
      for _,c in ipairs(api.score_columns) do cols[c.name:lower()]=c end
      local id=cols._name_ or cols._model_
      if not id or not cols._type_ or id.type.kind~='character' or cols._type_.type.kind~='character' then
        fail(ast,'SCORE= requires _TYPE_ and _NAME_ or _MODEL_ fields')
      end
      for _,v in ipairs(variables) do
        local c=cols[v:lower()]
        if not c or c.type.kind~='numeric' then fail(var,'Missing numeric coefficient '..v) end
      end
      local domains=ctx.options.transpose_domains or {}
      local dataset=domains[symbols.dataset_key(api.score)] or domains[api.score:lower()] or {}
      local domain=dataset[id.name:lower()] or (id.attributes or {}).models
      if not domain or #domain==0 then fail(ast,'Supply --transpose-domains for score names in '..api.score..'.'..id.name) end
      local labels={}
      for _,d in ipairs(domain) do
        if type(d.value)~='string' or type(d.column_name)~='string' or labels[d.value] then
          fail(ast,'Expected unique character score names mapped to output columns')
        end
        labels[d.value]=d.column_name
        out[#out+1]=field(d.column_name)
      end
      return finish('model_score',{variables,kind,labels,id.name,hdr.PREDICT or false,hdr.NOSTD or false},api.target,out)
    elseif proc=='PRINCOMP' then
      local hdr=options(ast.header_tokens,1,ast,{N=true,COV='flag',PREFIX=true,STD='flag',STANDARD='flag',NOPRINT='flag'})
      local count=tonumber(hdr.N or #variables)
      if not count or count<1 or count>#variables or count%1~=0 or #variables>16 then
        fail(ast,'Use up to 16 numeric variables and N= between 1 and their count')
      end
      if hdr.NOPRINT and not api.target then fail(ast,'NOPRINT requires OUT=') end
      local prefix=hdr.PREFIX or 'Prin'
      if not prefix:match('^[%a_][%w_]*$') then fail(ast,'Expected a column prefix') end
      for i=1,count do out[#out+1]=field(prefix..i) end
      return finish('model_princomp',{variables,count,prefix,hdr.COV or false,hdr.STD or hdr.STANDARD or false,
        api.target~=nil},api.target,out)
    else
      no_out()
      local hdr=options(ast.header_tokens,1,ast,{METHOD=true})
      if (hdr.METHOD or ''):upper()~='WARD' then fail(ast,'Expected METHOD=WARD') end
      local id=take('ID')
      if id and #id.tokens~=2 then fail(id,'Expected one ID field') end
      if #variables>32 then fail(ast,'Ward clustering supports up to 32 variables') end
      bounded(512,'complete observations')
      return finish('model_ward',{variables,id and column(id.tokens[2],id,true) or false})
    end
  end
  no_out()
  local allowed={
    REG={OUTEST='dataset',NOPRINT='flag'},GLM={NOPRINT='flag'},GENMOD={},
    LOGISTIC={DESCENDING='flag',DESC='flag',NOPRINT='flag'},MIXED={METHOD=true},
    PHREG={},LIFETEST={OUTSURV='dataset',METHOD=true,NOPRINT='flag'}}
  local header=options(ast.header_tokens,1,ast,allowed[proc])
  local life=proc=='LIFETEST'
  local model=take(life and 'TIME' or 'MODEL',true)
  local tokens=model.tokens
  local i=2
  local y=column(tokens[i],model,proc=='LOGISTIC')
  i=i+1
  local status,censors=false,{}
  if proc=='PHREG' or life then
    if raw(tokens[i])=='*' then
      status=column(tokens[i+1],model)
      i=i+2
      if raw(tokens[i])~='(' then fail(model,'Expected censor values in parentheses') end
      i=i+1
      while tokens[i] and raw(tokens[i])~=')' do
        local v=tonumber(tokens[i].raw)
        if not v or math.abs(v)==math.huge then fail(model,'Expected numeric censor values') end
        censors[#censors+1]=v
        i=i+1
      end
      if not tokens[i] or #censors==0 then fail(model,'Expected censor values in parentheses') end
      i=i+1
    end
    if life then
      if tokens[i] or not ({KM=true,PL=true})[(header.METHOD or 'KM'):upper()] then
        fail(model,'Use a TIME variable, optional censoring and METHOD=KM')
      end
      if header.NOPRINT and not header.OUTSURV then fail(ast,'NOPRINT requires OUTSURV=') end
      local strata=take('STRATA')
      local groups,cols={},{}
      if strata then
        groups=names(strata.tokens,2,strata,true)
        for j,g in ipairs(groups) do cols[j]=api.column(strata.tokens[j+1],strata) end
      end
      for _,v in ipairs{y,'SURVIVAL','SDF_STDERR','_CENSOR_','_AT_RISK_','_EVENTS_','_CENSORED_'} do
        cols[#cols+1]=field(v)
      end
      return finish('model_survival',{y,status,censors,groups},header.OUTSURV,cols)
    end
  end
  local event=false
  if proc=='LOGISTIC' and raw(tokens[i])=='(' then
    if not tokens[i+1] or tokens[i+1].key~='EVENT' or raw(tokens[i+2])~='=' or raw(tokens[i+4])~=')' then
      fail(model,'Use response(EVENT=value) for binary logistic regression')
    end
    event=unquote(tokens[i+3])
    i=i+5
  end
  if raw(tokens[i])~='=' then fail(model,'Expected MODEL response = predictors') end
  i=i+1
  local effects,seen,classes={},{},{}
  local class=take('CLASS')
  if class then
    if proc=='REG' or proc=='PHREG' or proc=='LOGISTIC' then fail(class,'Use numeric predictors or explicit dummy variables') end
    local _,lookup=names(class.tokens,2,class,true)
    classes=lookup
  end
  while tokens[i] and raw(tokens[i])~='/' do
    local value=column(tokens[i],model,true)
    if not classes[value] then column(tokens[i],model) end
    if value==y or seen[value] then fail(model,'Repeated response or effect '..value) end
    effects[#effects+1]=value
    seen[value]=true
    i=i+1
  end
  if #effects>16 then fail(model,'Use up to 16 main effects') end
  local model_opts={REG={NOINT='flag'},GLM={SOLUTION='flag'},GENMOD={DIST=true,LINK=true},
    PHREG={TIES=true},LOGISTIC={LINK=true},MIXED={SOLUTION='flag',S='flag'}}
  local opts=options(tokens,i+1,model,model_opts[proc])
  if tokens[i] and not tokens[i+1] then fail(model,'Expected options after /') end
  local output=take('OUTPUT')
  local results,cols={}, {table.unpack(api.columns)}
  if output then
    if header.OUTEST or proc=='MIXED' or proc=='PHREG' then fail(output,'Unsupported combination of OUTPUT and model options') end
    local data=options(output.tokens,2,output,{OUT='dataset',P=true,PRED=true,PREDICTED=true,R=true,RESIDUAL=true})
    if not data.OUT then fail(output,'Expected OUTPUT OUT=') end
    for _,key in ipairs{'P','PRED','PREDICTED','R','RESIDUAL'} do
      local label=data[key]
      if label then
        local which=key:sub(1,1)=='P' and 'pred' or 'resid'
        if results[which] or not label:match('^[%a_][%w_]*$') then fail(output,'Expected distinct prediction or residual aliases') end
        results[which]=label
        cols[#cols+1]=field(label)
      end
    end
    if not next(results) then fail(output,'Specify P= or R=') end
    results.target=data.OUT
  end
  if header.NOPRINT and not results.target and not header.OUTEST then fail(ast,'NOPRINT requires an output table') end
  local subject
  if proc=='MIXED' then
    local random=take('RANDOM',true)
    local t=random.tokens
    if not t[2] or t[2].key~='INTERCEPT' or raw(t[3])~='/' or not t[4] or t[4].key~='SUBJECT' or
        raw(t[5])~='=' or #t~=6 or (header.METHOD or 'REML'):upper()~='REML' then
      fail(random,'Expected REML and RANDOM INTERCEPT / SUBJECT=variable')
    end
    subject=column(t[6],random,true)
  end
  local categorical={}
  for k in pairs(classes) do
    if seen[k] then categorical[#categorical+1]=k
    elseif k~=subject then fail(class,'CLASS variable not used in the model: '..k) end
  end
  table.sort(categorical)
  if proc=='PHREG' then
    if #effects==0 or (opts.TIES or 'BRESLOW'):upper()~='BRESLOW' then fail(model,'Expected covariates with TIES=BRESLOW') end
    bounded(25000,'time and covariate patterns')
    return finish('model_cox',{y,status,censors,effects})
  elseif proc=='LOGISTIC' then
    local link=(opts.LINK or 'LOGIT'):upper()
    if link~='LOGIT' and link~='GLOGIT' or link=='GLOGIT' and (output or event) or results.resid then
      fail(model,'Use LOGIT or GLOGIT. Prediction output requires binary LOGIT and P=')
    end
    bounded(25000,'response and predictor patterns')
    return finish('model_logistic',{y,effects,event,header.DESC or header.DESCENDING or false,link=='GLOGIT',
      results.pred or false},results.target,cols)
  elseif proc=='MIXED' then
    bounded(5000,'subjects')
    return finish('model_mixed',{y,effects,categorical,subject})
  elseif proc=='GENMOD' and (not ({NORMAL=true,NOR=true})[(opts.DIST or 'NORMAL'):upper()] or
      (opts.LINK or 'IDENTITY'):upper()~='IDENTITY') then
    fail(model,'GENMOD supports DIST=NORMAL with LINK=IDENTITY')
  end
  if opts.NOINT and #effects==0 then fail(model,'NOINT needs at least one predictor') end
  if header.OUTEST then
    cols={field('_MODEL_',32),field('_TYPE_',8),field('_DEPVAR_',32),field('_RMSE_')}
    cols[1].attributes={models={{value='MODEL1',column_name='MODEL1'}}}
    if not opts.NOINT then cols[#cols+1]=field('Intercept') end
    for _,x in ipairs(effects) do cols[#cols+1]=field(x) end
    cols[#cols+1]=field(y)
    results.est=true
  end
  return finish('model_linear',{y,effects,categorical,opts.NOINT or false,results,proc},
    header.OUTEST or results.target,cols)
end
return M
