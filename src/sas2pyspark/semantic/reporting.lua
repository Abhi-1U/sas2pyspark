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

--- Resolve display and grouping roles while SAS columns and order are available.
local M={}
local stats={N='N',SUM='Sum',MEAN='Mean',MIN='Min',MAX='Max',NMISS='NMiss',STD='Std',STDDEV='Std',VAR='Var'}
local function field(name,width)
  return {name=name,type=width and {kind='character',length=width} or {kind='numeric'}}
end
local function option(t) return t and (t.key or t.raw) end
local function fail(api,node,message)
  api.reject(node,'SEM-REPORT',message)
end
local function text(api,t,st)
  if not t or t.type~='literal' or t.raw:sub(-1)~=t.raw:sub(1,1) then
    fail(api,st,'Expected a quoted heading')
  end
  local q=t.raw:sub(1,1)
  return (t.raw:sub(2,-2):gsub(q..q,q))
end

-- Every option must be consumed. Unsupported presentation requests must not
-- silently turn a grouped report into a list of records.
local function options(api,st,tokens,i,spec)
  local result={}
  while tokens[i] do
    local key=option(tokens[i])
    if not spec[key] or result[key] then fail(api,st,'Unexpected or repeated option '..key) end
    if spec[key]=='flag' then
      result[key]=true
      i=i+1
    else
      if option(tokens[i+1])~='=' or not tokens[i+2] then fail(api,st,'Expected '..key..'=value') end
      result[key]=tokens[i+2]
      i=i+3
    end
  end
  return result
end
local function statements(ast,api,allowed)
  local body={}
  for _,st in ipairs(ast.statements) do
    local name=option(st.tokens[1])
    if not allowed[name] then fail(api,st,'Unsupported '..ast.procedure..' statement '..name) end
    if name=='DEFINE' then
      body.DEFINE=body.DEFINE or {}
      body.DEFINE[#body.DEFINE+1]=st
    else
      if body[name] then fail(api,st,'Repeated '..name..' statement') end
      body[name]=st
    end
  end
  return body
end
local function columns(api,st,numeric)
  if not st then return {} end
  local cols,seen={},{}
  if #st.tokens==1 then fail(api,st,'Expected a variable list') end
  for i=2,#st.tokens do
    local col=api.column(st.tokens[i],st)
    if seen[col.name] then fail(api,st,'Repeated variable '..col.name) end
    if numeric and col.type.kind~='numeric' then fail(api,st,'Expected a numeric variable for '..col.name) end
    seen[col.name]=true
    cols[#cols+1]=col
  end
  return cols
end
local function names(cols)
  local result={}
  for i,c in ipairs(cols) do result[i]=c.name end
  return result
end
local function by_name(cols)
  local result={}
  for _,c in ipairs(cols) do result[c.name:lower()]=c end
  return result
end
local function characters(cols)
  local fields={}
  for _,c in ipairs(cols) do
    if c.type.kind=='character' then fields[#fields+1]=c.name end
  end
  return fields
end
local function grouped(api,cols,st)
  for _,c in ipairs(cols) do
    if c.attributes and c.attributes.format then
      fail(api,st,'Create an explicit key before grouping formatted variable '..c.name)
    end
  end
end
local function sequence(api,ast)
  local meta=api.order() or {}
  local terms=meta.sequence or (meta.stable and meta.unique and meta.key and {{name=meta.key}}) or {}
  local map,order=by_name(api.columns),{}
  for _,term in ipairs(terms) do
    local col=map[term.name:lower()]
    if not col then fail(api,ast,'Unavailable observation key '..term.name) end
    order[#order+1]={col.name,term.descending or false}
  end
  if #order==0 then
    api.warn(ast,'SAS-PRINT-ORDER','PRINT observation numbers use input values. Recompile with --observation-order order.csv to specify the SAS sequence.')
    for _,col in ipairs(api.columns) do order[#order+1]={col.name,false} end
  end
  return order
end
local function unique(api,ast,cols)
  local seen={}
  for _,c in ipairs(cols) do
    if seen[c.name:lower()] then fail(api,ast,'Duplicate output column '..c.name) end
    seen[c.name:lower()]=true
  end
end

local function listing(ast,api)
  if api.target then fail(api,ast,'PROC PRINT returns a query result. Remove OUT=') end
  local opts=options(api,ast,ast.header_tokens,1,{NOOBS='flag',LABEL='flag',OBS='value'})
  local body=statements(ast,api,{VAR=true,ID=true,SUM=true,BY=true})
  local by,ids,sums=columns(api,body.BY),columns(api,body.ID),columns(api,body.SUM,true)
  grouped(api,by,body.BY)
  local cfg={by=names(by),chars=characters(by),fields={},sums=names(sums),order={}}
  local out,seen={},{}
  local function include(c,allow_seen)
    if seen[c.name] then
      if not allow_seen then fail(api,ast,'Repeated PRINT variable '..c.name) end
      return
    end
    seen[c.name]=true
    local heading=opts.LABEL and c.attributes and c.attributes.label
    heading=heading and heading~='' and heading or c.name
    cfg.fields[#cfg.fields+1]={c.name,heading}
    out[#out+1]={name=heading}
  end
  if opts.OBS and (opts.NOOBS or #ids>0) then fail(api,ast,'Choose OBS=, NOOBS or ID') end
  if not opts.NOOBS and #ids==0 then
    cfg.obs=opts.OBS and text(api,opts.OBS,ast) or 'Obs'
    if cfg.obs=='' then fail(api,ast,'Expected a nonempty observation heading') end
    cfg.order=sequence(api,ast)
    out[#out+1]={name=cfg.obs}
  end
  for _,c in ipairs(by) do include(c) end
  for _,c in ipairs(ids) do include(c,true) end
  for _,c in ipairs(body.VAR and columns(api,body.VAR) or api.columns) do include(c,not body.VAR) end
  local by_keys,id_keys=by_name(by),by_name(ids)
  for _,c in ipairs(sums) do
    if by_keys[c.name:lower()] or id_keys[c.name:lower()] then fail(api,body.SUM,'Cannot sum a BY or ID key') end
    include(c,true)
  end
  if #sums>0 then out[#out+1]={name='_BREAK_'} end
  for _,item in ipairs(cfg.fields) do
    if cfg.obs and item[1]:lower()==cfg.obs:lower() or #sums>0 and item[1]:lower()=='_break_' then
      fail(api,ast,'Reserved PRINT column '..item[1])
    end
  end
  unique(api,ast,out)
  return {fn='report_print',args={cfg}}
end

local function definition(api,st)
  local t=st.tokens
  if not t[2] or option(t[3])~='/' or not t[4] then fail(api,st,'Expected DEFINE variable / usage') end
  local col=api.column(t[2],st)
  local role,stat,label,descending
  for i=4,#t do
    local k=option(t[i])
    if k=='GROUP' or k=='ORDER' or k=='DISPLAY' or k=='ANALYSIS' then
      if role then fail(api,st,'Repeated DEFINE usage') end
      role=k
    elseif stats[k] and not stat then stat=stats[k]
    elseif k=='DESCENDING' and not descending then descending=true
    elseif t[i].type=='literal' and not label then label=text(api,t[i],st)
    else fail(api,st,'Unsupported or repeated DEFINE option '..k) end
  end
  role=role or (col.type.kind=='numeric' and 'ANALYSIS' or 'DISPLAY')
  if role=='ANALYSIS' and col.type.kind~='numeric' then fail(api,st,'ANALYSIS requires a numeric column') end
  if stat and role~='ANALYSIS' then fail(api,st,'Use a statistic only with ANALYSIS') end
  if descending and role~='GROUP' and role~='ORDER' then fail(api,st,'DESCENDING requires ORDER or GROUP') end
  return col,{role=role,stat=stat or 'Sum',label=label,descending=descending or false}
end

local function report(ast,api)
  local opts=options(api,ast,ast.header_tokens,1,{NOWD='flag',NOWINDOWS='flag',MISSING='flag',NOPRINT='flag'})
  if opts.NOPRINT and not api.target then fail(api,ast,'NOPRINT requires OUT=') end
  local body=statements(ast,api,{BY=true,COLUMN=true,COLUMNS=true,DEFINE=true,RBREAK=true})
  if body.COLUMN and body.COLUMNS then fail(api,ast,'Expected one COLUMN statement') end
  local column=body.COLUMN or body.COLUMNS
  local by=columns(api,body.BY)
  local vars=column and columns(api,column) or api.columns
  local cfg={by=names(by),keys={},order={},stats={},fields={},missing=opts.MISSING or false,
    summary=true,breaks=api.target~=nil or body.RBREAK~=nil,total=body.RBREAK~=nil}
  local defined,available={},by_name(vars)
  for _,st in ipairs(body.DEFINE or {}) do
    local c,def=definition(api,st)
    if not available[c.name:lower()] or defined[c.name] then fail(api,st,'Expected one DEFINE per COLUMN variable') end
    defined[c.name]=def
  end
  local out,grouped_cols={},{}
  grouped(api,by,body.BY)
  for _,c in ipairs(by) do out[#out+1]=c;cfg.fields[#cfg.fields+1]={c.name,c.name} end
  local byset=by_name(by)
  for _,c in ipairs(vars) do
    if not byset[c.name:lower()] then
      local def=defined[c.name] or {role=c.type.kind=='character' and 'DISPLAY' or 'ANALYSIS',stat='Sum'}
      if def.role=='GROUP' or def.role=='ORDER' then
        cfg.keys[#cfg.keys+1]=c.name
        cfg.order[#cfg.order+1]={c.name,def.descending or false}
        grouped_cols[#grouped_cols+1]=c
      end
      if def.role=='ORDER' or def.role=='DISPLAY' then cfg.summary=false end
      if def.role=='ANALYSIS' then cfg.stats[#cfg.stats+1]={c.name,def.stat,c.name} end
      local entry=def.role=='ANALYSIS' and field(c.name) or {name=c.name,type=c.type,attributes=c.attributes}
      if def.label then entry.attributes={label=def.label} end
      out[#out+1]=entry
      cfg.fields[#cfg.fields+1]={c.name,not api.target and def.label or c.name}
    elseif column or defined[c.name] then fail(api,ast,'BY keys are already included in the result') end
  end
  if #out==#by then fail(api,ast,'Expected at least one non-BY column') end
  if body.RBREAK then
    local t=body.RBREAK.tokens
    if #t~=4 or option(t[2])~='AFTER' or option(t[3])~='/' or option(t[4])~='SUMMARIZE' or #cfg.stats==0 then
      fail(api,body.RBREAK,'Expected RBREAK AFTER / SUMMARIZE with analysis variables')
    end
  end
  if not cfg.summary then
    for _,stat in ipairs(cfg.stats) do
      if stat[2]~='Sum' and stat[2]~='Mean' and stat[2]~='Min' and stat[2]~='Max' then
        fail(api,ast,'Use GROUP or remove detail variables for this statistic')
      end
    end
  end
  grouped(api,grouped_cols,ast)
  cfg.chars=characters(grouped_cols)
  for _,name in ipairs(characters(by)) do cfg.chars[#cfg.chars+1]=name end
  local headings={}
  for _,f in ipairs(cfg.fields) do headings[#headings+1]={name=f[2]} end
  if cfg.breaks then
    out[#out+1]=field('_BREAK_',32)
    headings[#headings+1]={name='_BREAK_'}
  end
  unique(api,ast,headings)
  return {fn='report_table',args={cfg},target=api.target,columns=api.target and out or nil}
end

-- TABULATE accepts class crossings in the first dimension, followed by
-- class crossings and/or analysis variables with optional statistic lists.
local function tabulate(ast,api)
  local opts=options(api,ast,ast.header_tokens,1,{MISSING='flag'})
  local body=statements(ast,api,{BY=true,CLASS=true,VAR=true,TABLE=true,TABLES=true})
  local st=body.TABLE or body.TABLES
  if not st or body.TABLE and body.TABLES then fail(api,ast,'Expected one TABLE statement') end
  local by,class,vars=columns(api,body.BY),columns(api,body.CLASS),columns(api,body.VAR,true)
  local cl,va=by_name(class),by_name(vars)
  grouped(api,by,body.BY)
  grouped(api,class,ast)
  local cfg={by=names(by),class=names(class),chars=characters(class),missing=opts.MISSING or false,
             stats={},total=false,aux=api.target~=nil}
  for _,name in ipairs(characters(by)) do cfg.chars[#cfg.chars+1]=name end
  local out={}
  for _,c in ipairs(by) do out[#out+1]=c end
  for _,c in ipairs(class) do
    if va[c.name:lower()] then fail(api,ast,'A variable cannot be both CLASS and VAR') end
    out[#out+1]=c
  end
  local t,i,seen=st.tokens,2,{}
  local function accept(value)
    if option(t[i])==value then i=i+1;return true end
  end
  local function cross()
    local n=0
    while t[i] and cl[t[i].raw:lower()] do
      local k=t[i].raw:lower()
      if seen[k] then fail(api,st,'Repeated CLASS key '..k) end
      seen[k]=true
      i=i+1
      n=n+1
      if option(t[i])~='*' or not t[i+1] or not cl[t[i+1].raw:lower()] then break end
      i=i+1
    end
    return n
  end
  local function add(col,stat)
    local name=col and col.name..'_'..stat or stat
    cfg.stats[#cfg.stats+1]={col and col.name or '',stat,name}
    out[#out+1]=field(name)
  end
  local rows=cross()
  if rows>0 and accept('ALL') then cfg.total=true end
  local dimension=rows
  if accept(',') then
    if rows==0 or not t[i] then fail(api,st,'Incomplete TABLE dimensions') end
    dimension=cross()
  end
  local crossed=dimension>0 and t[i]~=nil
  if crossed and (not accept('*') or not t[i]) then fail(api,st,'Expected CLASS*measure in TABLE') end
  for key in pairs(cl) do if not seen[key] then fail(api,st,'Expected CLASS variable '..key..' in TABLE') end end
  cfg.aux=cfg.aux or cfg.total
  if cfg.aux then
    out[#out+1]=field('_TYPE_',math.max(1,#class))
    out[#out+1]=field('_PAGE_')
    out[#out+1]=field('_TABLE_')
  end
  if cfg.total and rows~=#class then fail(api,st,'ALL requires all CLASS keys on the row dimension') end
  while t[i] do
    local c=va[t[i].raw:lower()]
    if c then
      i=i+1
      if accept('*') then
        local list=accept('(')
        repeat
          local stat=stats[option(t[i])]
          if not stat then fail(api,st,'Expected a supported TABLE statistic') end
          add(c,stat)
          i=i+1
        until not list or accept(')')
      else add(c,'Sum') end
    elseif accept('N') then add(nil,'N')
    else fail(api,st,'Expected a VAR variable or N in TABLE') end
    if crossed and t[i] then fail(api,st,'Only one measure may be crossed with a CLASS variable') end
  end
  if #cfg.stats==0 then
    if rows==0 then fail(api,st,'Empty TABLE expression') end
    add(nil,'N')
  end
  unique(api,ast,out)
  return {fn='report_tabulate',args={cfg},target=api.target,columns=api.target and out or nil}
end

local function chart(ast,api)
  if api.target then fail(api,ast,'The chart is returned in queries. Remove OUT=') end
  options(api,ast,ast.header_tokens,1,{})
  local panel,plot
  for _,st in ipairs(ast.statements) do
    if option(st.tokens[1])=='PANELBY' then
      if panel or ast.procedure~='SGPANEL' then fail(api,st,'Use one PANELBY in PROC SGPANEL') end
      panel=columns(api,st)
      grouped(api,panel,st)
    elseif plot then fail(api,st,'Use one plot per procedure')
    else plot=st end
  end
  if not plot or ast.procedure=='SGPANEL' and not panel then fail(api,ast,'Expected a plot and PANELBY for SGPANEL') end
  local t=plot.tokens
  local kind=option(t[1])
  local classic=ast.procedure=='GCHART'
  local cfg={kind=kind,panels=names(panel or {}),chars=characters(panel or {})}
  local fn
  if not t[2] then fail(api,plot,'Expected a chart variable') end
  local function numeric(token)
    if not token then fail(api,plot,'Missing chart variable') end
    local c=api.column(token,plot)
    if c.type.kind~='numeric' then fail(api,plot,'Expected numeric variable '..c.name) end
    return c.name
  end
  if kind=='VBAR' or kind=='HBAR' then
    local c=api.column(t[2],plot)
    grouped(api,{c},plot)
    if t[3] and option(t[3])~='/' then fail(api,plot,'Use a slash before bar options') end
    local opts=options(api,plot,t,4,classic and {SUMVAR=true,TYPE=true,DISCRETE='flag',MISSING='flag'}
      or {RESPONSE=true,STAT=true,MISSING='flag'})
    if classic and c.type.kind=='numeric' and not opts.DISCRETE then fail(api,plot,'GCHART numeric bars require DISCRETE') end
    cfg.x=c.name
    if c.type.kind=='character' then cfg.chars[#cfg.chars+1]=c.name end
    local response=opts.RESPONSE or opts.SUMVAR
    cfg.y=response and numeric(response) or nil
    cfg.stat=option(opts.STAT or opts.TYPE) or (response and 'SUM' or 'FREQ')
    cfg.missing=opts.MISSING or false
    if (not response and cfg.stat~='FREQ') or (response and cfg.stat~='SUM' and cfg.stat~='MEAN') then
      fail(api,plot,'Use frequency bars or a numeric response with SUM or MEAN')
    end
    fn='report_bars'
  elseif kind=='HISTOGRAM' and not classic then
    cfg.x=numeric(t[2])
    if t[3] and option(t[3])~='/' then fail(api,plot,'Use a slash before histogram options') end
    local opts=options(api,plot,t,4,{BINWIDTH=true,SCALE=true})
    cfg.stat=option(opts.SCALE) or 'PERCENT'
    if not ({COUNT=true,PERCENT=true,PROPORTION=true})[cfg.stat] then fail(api,plot,'Use SCALE=COUNT, PERCENT or PROPORTION') end
    if opts.BINWIDTH then
      cfg.width=tonumber(opts.BINWIDTH.raw)
      if not cfg.width or cfg.width<=0 or cfg.width>=math.huge then fail(api,plot,'BINWIDTH must be finite and positive') end
    end
    fn='report_histogram'
  elseif (kind=='SERIES' or kind=='SCATTER') and not classic then
    local opts=options(api,plot,t,2,{X=true,Y=true})
    cfg.x,cfg.y=numeric(opts.X),numeric(opts.Y)
    if kind=='SERIES' then api.warn(plot,'SAS-CHART-ORDER','Series points are connected in ascending X order. Use distinct X values in each panel.') end
    fn='report_points'
  else fail(api,plot,'Unsupported plot type '..kind) end
  return {fn=fn,args={cfg}}
end

function M.build(ast,ctx,api)
  if ast.procedure=='PRINT' then return listing(ast,api) end
  if ast.procedure=='REPORT' then return report(ast,api) end
  if ast.procedure=='TABULATE' then return tabulate(ast,api) end
  return chart(ast,api)
end
return M
