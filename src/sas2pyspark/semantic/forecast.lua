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

-- Validate the time axis, forecast specification and output descriptor together.
local M={}
local function numeric(name,kind)
  return {name=name,type={kind='numeric',semantic_kind=kind}}
end

local intervals={DAY=true,WEEK=true,MONTH=true,QTR=true,YEAR=true}
local alignment={BEGINNING='B',BEG='B',B='B',MIDDLE='M',MID='M',M='M',ENDING='E',END='E',E='E'}
local accumulators={TOTAL='SUM',SUM='SUM',AVERAGE='AVG',AVG='AVG',MEAN='AVG',
  MIN='MIN',MINIMUM='MIN',MAX='MAX',MAXIMUM='MAX',N='N',NMISS='NMISS',MEDIAN='MEDIAN',MED='MEDIAN',NONE='NONE'}
local transforms={MOVAVE=true,MOVSUM=true,MOVMIN=true,MOVMAX=true,MOVSTD=true,
  LAG=true,LEAD=true,DIF=true,PCTDIF=true,TRIMLEFT=true,TRIMRIGHT=true}

function M.build(ast,ctx,api)
  local proc=ast.procedure
  local target=api.target
  local function fail(st,msg)
    api.reject(st,'SEM-'..proc,msg)
  end
  local function name(token,st)
    if not token or not token.key then fail(st,'Expected an ordinary column name') end
    return api.column(token,st)
  end
  local function measure(token,st)
    local col=name(token,st)
    if col.type.kind~='numeric' then fail(st,'Expected a numeric series or ID for '..col.name) end
    return col.name
  end
  local function integer(value,lo,hi,st)
    local n=tonumber(value)
    if not n or n%1~=0 or n<lo or n>hi then fail(st,'Expected an integer between '..lo..' and '..hi) end
    return n
  end
  local function options(tokens,i,st,allowed)
    local result={}
    while i<=#tokens do
      local key=tokens[i].key
      local kind=allowed[key]
      if not kind or result[key]~=nil then fail(st,'Unsupported or repeated option '..tokens[i].raw) end
      if kind=='flag' then
        result[key]=true
        i=i+1
      else
        if not tokens[i+1] or tokens[i+1].raw~='=' or not tokens[i+2] then fail(st,'Expected '..key..'=value') end
        i=i+2
        if kind=='dataset' then
          if target then fail(st,'Use one forecast output dataset') end
          target,i=api.dataset(tokens,i,st)
          result[key]=target
        elseif kind=='column' then
          result[key]=measure(tokens[i],st)
          i=i+1
        else
          local sign=''
          if kind=='number' and tokens[i].raw=='-' then sign='-'; i=i+1 end
          if not tokens[i] then fail(st,'Expected a value for '..key) end
          local value=sign..(tokens[i].key or tokens[i].raw)
          if kind=='number' then
            value=tonumber(value)
            if not value or math.abs(value)>=math.huge then fail(st,'Expected a finite number for '..key) end
          end
          result[key]=value
          i=i+1
        end
      end
    end
    return result
  end

  local allowed={
    TIMESERIES={BY=true,ID=true,VAR=true}, ESM={BY=true,ID=true,FORECAST=true},
    EXPAND={BY=true,ID=true,CONVERT=true}, ARIMA={BY=true,IDENTIFY=true,ESTIMATE=true,FORECAST=true},
  }
  local headers={
    TIMESERIES={NOPRINT='flag'},ESM={NOPRINT='flag',LEAD='number'},
    EXPAND={METHOD=true},ARIMA={NOPRINT='flag'},
  }
  local header=options(ast.header_tokens,1,ast,headers[proc])
  local body,conversions={},{}
  for _,st in ipairs(ast.statements) do
    local keyword=st.tokens[1].key
    if not allowed[proc][keyword] or body[keyword] then
      fail(st,'Unsupported or repeated statement '..st.tokens[1].raw)
    end
    if proc=='ARIMA' then
      if keyword=='ESTIMATE' and not body.IDENTIFY then fail(st,'Specify IDENTIFY before ESTIMATE') end
      if keyword=='FORECAST' and not body.ESTIMATE then fail(st,'Specify ESTIMATE before FORECAST') end
    end
    if keyword=='CONVERT' then conversions[#conversions+1]=st
    else body[keyword]=st end
  end
  local columns,used,by={},{},{}
  local function output(col,st)
    if used[col.name:lower()] then fail(st or ast,'Duplicate output column '..col.name) end
    used[col.name:lower()]=true
    columns[#columns+1]=col
  end
  if body.BY then
    local st=body.BY
    for i=2,#st.tokens do
      local col=name(st.tokens[i],st)
      output(col,st)
      by[#by+1]=col.name
    end
    if #by==0 then fail(st,'Expected BY columns') end
  end
  local function spec(fn,args)
    if not target and header.NOPRINT then fail(ast,'Supply an OUT= destination with NOPRINT') end
    return {fn=fn,target=target,columns=columns,args=args}
  end
  local function order(id)
    if id then return {{id,false}} end
    local metadata=api.order()
    local sequence=metadata.sequence
    if not sequence and metadata.stable and metadata.unique and type(metadata.key)=='string'
       and (metadata.source=='metadata' or metadata.source=='proven') then
      sequence={{name=metadata.key}}
    end
    local keys={}
    if sequence and #sequence>0 then
      for _,key in ipairs(sequence) do
        local found
        for _,col in ipairs(api.columns) do
          if (col.source_name or col.name):lower()==key.name:lower() then found=col.name;break end
        end
        if not found then fail(ast,'Missing observation order column '..key.name) end
        keys[#keys+1]={found,not not key.descending}
      end
    elseif ctx.options.spark_fidelity=='idiomatic' then
      api.warn(ast,'SAS-ORDER-003',proc..' uses input values to order rows. Recompile with --observation-order order.csv to specify the original sequence.')
      for _,col in ipairs(api.columns) do keys[#keys+1]={col.name,false} end
    else
      fail(ast,proc..' requires an ID or --observation-order')
    end
    return keys
  end
  local id
  if body.ID then
    id=measure(body.ID.tokens[2],body.ID)
    output(numeric(id,proc~='EXPAND' and 'date' or nil),body.ID)
  end

  if proc=='EXPAND' then
    if body.ID and #body.ID.tokens~=2 then fail(body.ID,'Expected a single ID variable') end
    if header.METHOD and header.METHOD~='NONE' and header.METHOD~='SPLINE' then
      fail(ast,'Expected METHOD=NONE or METHOD=SPLINE')
    end
    if not id then output(numeric('TIME')) end
    if #conversions==0 then fail(ast,'Expected a CONVERT statement') end
    local plans={}
    for _,st in ipairs(conversions) do
      local t=st.tokens
      local input=measure(t[2],st)
      local dest,i=input,3
      if t[i] and t[i].raw=='=' then
        if not t[i+1] or t[i+1].type~='word' then fail(st,'Expected CONVERT target') end
        dest=ctx.options.preserve_source_names and t[i+1].raw or t[i+1].raw:lower()
        i=i+2
      end
      output(numeric(dest),st)
      local ops={}
      if t[i] then
        if t[i].raw~='/' or not t[i+3] or
            not ({TRANSFORMOUT=true,TRANSOUT=true,TOUT=true,TRANSFORM=true})[t[i+1].key]
            or t[i+2].raw~='=' or t[i+3].raw~='(' or t[#t].raw~=')' then
          fail(st,'Expected / TRANSFORMOUT=(operation width)')
        end
        i=i+4
        while i<#t do
          local op=t[i].key
          if not transforms[op] then fail(st,'Unsupported transformation '..t[i].raw) end
          local size=1
          if t[i+1].type=='number' then
            size=integer(t[i+1].raw,1,100000,st)
            i=i+1
          elseif op:match('^MOV') or op:match('^TRIM') then fail(st,'Expected a window length for '..op) end
          ops[#ops+1]={op,size}
          i=i+1
        end
        if #ops==0 then fail(st,'Empty TRANSFORMOUT list') end
      end
      plans[#plans+1]={input,dest,ops}
    end
    local copy={}
    for _,col in ipairs(api.columns) do
      if not used[col.name:lower()] then output(col); copy[#copy+1]=col.name end
    end
    local fn=header.METHOD=='NONE' and 'forecast_expand' or 'forecast_expand_spline'
    return spec(fn,{by,id or false,order(id),plans,copy})
  end

  if proc=='ARIMA' then
    local identify=body.IDENTIFY
    if not identify then fail(ast,'Expected IDENTIFY VAR=series') end
    local t=identify.tokens
    if #t<4 or t[2].key~='VAR' or t[3].raw~='=' then fail(identify,'Expected IDENTIFY VAR=series') end
    local variable=measure(t[4],identify)
    local i,diff=5,false
    if t[i] and t[i].raw=='(' then
      if not t[i+2] or t[i+1].raw~='1' or t[i+2].raw~=')' then fail(identify,'Only first differences (1) are supported') end
      i,diff=i+3,true
    end
    local identify_opts=options(t,i,identify,{NLAG='number',NOPRINT='flag'})
    local nlag=identify_opts.NLAG and integer(identify_opts.NLAG,1,1000,identify) or 0
    if not body.ESTIMATE then
      if target or identify_opts.NOPRINT then fail(identify,'IDENTIFY alone returns an autocorrelation report') end
      for _,key in ipairs{'LAG','COV','CORR','PARTCORR'} do output(numeric(key)) end
      return spec('forecast_identify',{by,order(),variable,diff,nlag})
    end
    local estimate=options(body.ESTIMATE.tokens,2,body.ESTIMATE,{P='number',Q='number',METHOD=true,NOINT='flag'})
    local p=integer(estimate.P or 0,0,12,body.ESTIMATE)
    if estimate.METHOD and estimate.METHOD~='CLS' or (estimate.Q or 0)~=0 then
      fail(body.ESTIMATE,'Expected conditional least squares for an ARIMA(p,d,0) model')
    end
    if not body.FORECAST then fail(ast,'Follow ESTIMATE with FORECAST') end
    local f=options(body.FORECAST.tokens,2,body.FORECAST,{ID='column',INTERVAL=true,LEAD='number',OUT='dataset',NOPRINT='flag'})
    local lead=integer(f.LEAD or 24,0,10000,body.FORECAST)
    if f.INTERVAL and (not f.ID or not intervals[f.INTERVAL]) then fail(body.FORECAST,'Use ID= with DAY, WEEK, MONTH, QTR or YEAR') end
    if f.ID then output(numeric(f.ID,f.INTERVAL and 'date' or nil)) end
    for _,key in ipairs{variable,'FORECAST','STD','L95','U95','RESIDUAL'} do output(numeric(key)) end
    api.warn(ast,'SAS-ARIMA-CLS','ARIMA fits conditional least squares on complete lag rows. Fit initialization and forecast limits can differ from SAS.')
    return spec('forecast_arima',{by,order(f.ID),variable,diff,p,not estimate.NOINT,lead,f.ID or false,f.INTERVAL or false})
  end

  if not body.ID then fail(ast,'Specify ID date INTERVAL= for '..proc) end
  local opts=options(body.ID.tokens,3,body.ID,{INTERVAL=true,ACCUMULATE=true,SETMISSING='number',ALIGN=true})
  if not intervals[opts.INTERVAL] then fail(body.ID,'Expected INTERVAL=DAY, WEEK, MONTH, QTR or YEAR') end
  local align=alignment[opts.ALIGN or 'B']
  if not align then fail(body.ID,'Expected ALIGN=BEGINNING, MIDDLE or END') end
  local st=body.VAR or body.FORECAST
  if not st then fail(ast,'Specify the series in a '..(proc=='ESM' and 'FORECAST' or 'VAR')..' statement') end
  local variables,i={},2
  while st.tokens[i] and st.tokens[i].raw~='/' do
    local variable=measure(st.tokens[i],st)
    output(numeric(variable),st)
    variables[#variables+1]=variable
    i=i+1
  end
  if #variables==0 or i==#st.tokens then fail(st,'Expected a series list and optional / options') end
  local extra=options(st.tokens,i+1,st,{MODEL=proc=='ESM',ACCUMULATE=true,SETMISSING='number'})
  local acc=accumulators[extra.ACCUMULATE or opts.ACCUMULATE or 'NONE']
  if not acc then fail(st,'Unsupported ACCUMULATE= method') end
  local args={by,id,variables,opts.INTERVAL,align,acc,extra.SETMISSING or opts.SETMISSING or false}
  if proc=='TIMESERIES' then return spec('forecast_timeseries',args) end
  local model=extra.MODEL or 'SIMPLE'
  if not ({SIMPLE=true,LINEAR=true,DOUBLE=true,NONE=true})[model] then
    fail(st,'Expected MODEL=SIMPLE, DOUBLE, LINEAR or NONE')
  end
  args[8],args[9]=integer(header.LEAD or 12,0,10000,ast),model
  if model~='NONE' then
    api.warn(ast,'SAS-ESM-FIT','ESM fits smoothing parameters by minimizing one-step squared error. Forecasts can differ from SAS initialization and optimization.')
  end
  return spec('forecast_esm',args)
end

return M
