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

--- A bounded SAS macro pre-pass. All offsets are one-based and half-open.
local span = require('sas2pyspark.lexer.span')
local literals = require('sas2pyspark.lexer.literals')
local lpeg = require('lpeg')
local raw_region = require('sas2pyspark.lexer.tokens').raw_region * lpeg.Cp()
local M = {}
local identifier = '[%a_][%w_]*'
local libname = '[Ll][Ii][Bb][Nn][Aa][Mm][Ee]%f[^%w_]()'
local options_stmt = '[Oo][Pp][Tt][Ii][Oo][Nn][Ss]%f[^%w_]()'
local directives = {LET=true,LOCAL=true,GLOBAL=true,INCLUDE=true,PUT=true,MACRO=true,MEND=true,DO=true,END=true,IF=true,ELSE=true}
local reserved = {THEN=true,TO=true,BY=true}
local functions = {EVAL=true,SYSEVALF=true,UPCASE=true,LOWCASE=true,STR=true,LENGTH=true,SCAN=true,SYSFUNC=true}
local max_integer = 9007199254740991
local scan_delimiters = ' !$%&()*+,-./;<^|'
local months={'JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'}

local function trim(s) return (s:gsub('^%s+',''):gsub('%s+$','')) end
-- Keep the original spelling for quoted references and the component offsets
-- for numeric references. Only literal, valid four-digit dates are typed.
local function literal_mdy(text)
  local a,m,b,d,c,y=text:lower():match('^mdy%s*%(%s*()(%d%d?)%s*,%s*()(%d%d?)%s*,%s*()(%d%d%d%d)%s*%)$')
  if not y or tonumber(y)<1000 or not literals.sas_date_to_days(tonumber(y),tonumber(m),tonumber(d)) then return end
  return {month=tonumber(m),day=tonumber(d),year=tonumber(y),offsets={a,b,c}}
end
local function space(s,p) return s:match('^%s*()',p) end
local function command(s,p) return s:match('^%%('..identifier..')()',p) end
local function integer(s)
  local v=math.tointeger(tonumber(s) or math.huge)
  if v and v>=-max_integer and v<=max_integer then return v end
end

-- Date-only macro calls use the compiler's Gregorian calendar. Evaluate
-- whole periods in calendar space so leap days and month ends survive.
local function calendar_date(text)
  local days=integer(text)
  if not days then
    local date,issues=literals.scan(text,1)
    if date and date.kind=='date' and #issues==0 and date.span.end_offset==#text+1 then days=date.value end
  end
  if days and math.abs(days)<=4000000 then
    local y,m,d=literals.days_to_ymd(days)
    if y>=1 and y<=9999 then return days,y,m,d end
  end
end

local function calendar_shift(args)
  if #args<3 or #args>4 then return end
  local unit=args[1].text:upper():gsub('S$','')
  local days,y,m,d=calendar_date(args[2].text)
  local offset=integer(args[3].text)
  local mode=args[4] and args[4].text:upper() or 'B'
  mode=({B='B',BEGINNING='B',E='E',END='E',S='S',SAME='S',SAMEDAY='S',M='M',MIDDLE='M'})[mode]
  if not days or not offset or math.abs(offset)>4000000 or not mode then return end
  local start,finish,same
  if unit=='DAY' or unit=='WEEK' then
    local width=unit=='DAY' and 1 or 7
    same=days+offset*width
    start=same-(same+5)%width -- The SAS epoch is a Friday.
    finish=start+width-1
  else
    local width=({MONTH=1,QTR=3,YEAR=12})[unit]
    if not width then return end
    local target=(m-1)+offset*width
    local first=target-target%width
    local function date(index,day)
      return literals.sas_date_to_days(y+index//12,index%12+1,day)
    end
    start=date(first,1)
    if not start then return end
    finish=(date(first+width,1) or literals.sas_date_to_days(9999,12,31)+1)-1
    same=date(target,d)
    while not same and d>28 do d=d-1; same=date(target,d) end
  end
  local result=({B=start,E=finish,M=(start+finish)//2,S=same})[mode]
  return result and calendar_date(result)
end

local function calendar_text(days,format)
  if not format then return tostring(days) end
  local _,y,m,d=calendar_date(days)
  if not y then return end
  format=format:upper()
  if format=='DATE9.' then return ('%02d%s%04d'):format(d,months[m],y) end
  if format=='YYMMN6.' then return ('%04d%02d'):format(y,m) end
  if format=='YYMMDDN8.' then return ('%04d%02d%02d'):format(y,m,d) end
  if format=='YYMMDD10.' or format=='E8601DA.' then return ('%04d-%02d-%02d'):format(y,m,d) end
  if format=='MONYY7.' then return ('%s%04d'):format(months[m],y) end
end

local function arithmetic(s,p,fail,float)
  local pos=1
  local label=float and '%sysevalf' or '%eval'
  local function checked(v)
    if float then
      v=tonumber(v)
      if v and math.abs(v)<math.huge then return v+0.0 end
      fail(p,'Expected a finite number in %sysevalf')
    end
    return integer(v) or fail(p,'Macro %eval integer is out of range')
  end
  local precedence={['+']=1,['-']=1,['*']=2,['/']=2}
  local expression
  expression=function(min,depth)
    pos=space(s,pos)
    if depth>32 then fail(p,'Macro '..label..' nesting exceeded 32') end
    local char=s:sub(pos,pos)
    local value
    if char=='(' then
      pos=pos+1
      value=expression(1,depth+1)
      if s:sub(pos,pos)~=')' then fail(p,'Expected closing parenthesis in '..label) end
      pos=pos+1
    elseif char=='+' or char=='-' then
      pos=pos+1
      value=expression(3,depth+1)
      if char=='-' then value=-value end
    else
      local digits,after=s:match('^(%d+)()',pos)
      if float then
        digits,after=s:match('^(%d*%.?%d+[eE][+-]?%d+)()',pos)
        if not digits then digits,after=s:match('^(%d*%.?%d+)()',pos) end
        if not digits then fail(p,'Expected a numeric expression in %sysevalf') end
      end
      if not digits then fail(p,'Macro %eval requires an integer expression') end
      value,pos=checked(digits),after
    end
    pos=space(s,pos)
    local op=s:sub(pos,pos)
    while precedence[op] and precedence[op]>=min do
      pos=pos+1
      local right=expression(precedence[op]+1,depth+1)
      if op=='+' then value=checked(value+right)
      elseif op=='-' then value=checked(value-right)
      elseif op=='*' then
        if not float and right~=0 and math.abs(value)>max_integer//math.abs(right) then
          fail(p,'Macro %eval integer is out of range')
        end
        value=checked(value*right)
      elseif float then
        if right==0 then fail(p,'Division by zero in macro %sysevalf') end
        value=checked(value/right)
      else
        if right==0 then fail(p,'Division by zero in macro %eval') end
        local magnitude=math.abs(value)//math.abs(right)
        value=(value<0)~=(right<0) and -magnitude or magnitude
      end
      op=s:sub(pos,pos)
    end
    return value
  end
  local value=expression(1,0)
  if pos<=#s then fail(p,'Unsupported operator in macro '..label) end
  return value
end

function M.expand(source,preserve_values,preserve_lists,retain,pyspark,sql_run,opts)
  if not source:find('[&%%][%a_&]') and not (sql_run and source:find('%%%s+[Ll][Ee][Tt]%s')) and not source:find(':',1,true)
      and not (pyspark and (source:find(libname) or source:find(options_stmt) or source:lower():find('symputx'))) then return source,{} end
  local main_locate=span.index(source)
  local n=#source
  local original_size,includes,active_includes=n,{},{}
  local function location(p,after)
    if p>original_size+1 then
      for i=#includes,1,-1 do
        local include=includes[i]
        if p>=include.first then return include.p,include.after,include.path end
      end
    end
    return p,after
  end
  local function locate(p,after)
    local a,b=location(p,after)
    return main_locate(a,b)
  end
  local function fail(pos,message)
    pos=math.min(pos,n+1)
    error({macro_error=true,code='MACRO-SUBSET',severity='error',message=message,
      span=locate(pos,math.min(pos+1,n+1))},0)
  end
  local function opaque(s,p)
    local c=s:sub(p,p)
    if c=="'" or c=='"' then
      local q=p+1
      while q<=#s do
        local last=s:find(c,q,true)
        if not last then return #s+1 end
        if s:sub(last+1,last+1)~=c then return last+1 end
        q=last+2
      end
      return #s+1
    end
    if s:sub(p,p+1)=='/*' then
      local close=s:find('*/',p+2,true)
      return close and close+2 or #s+1
    end
  end
  local function locate_delimiter(s,p,stop)
    local depth=0
    while p<=#s do
      local q=opaque(s,p)
      if q then p=q
      else
        local c=s:sub(p,p)
        if depth==0 and stop(p,c) then return p end
        if c=='(' then depth=depth+1 elseif c==')' then depth=depth-1 end
        p=p+1
      end
    end
  end
  local function semicolon(p,origin)
    return locate_delimiter(source,p,function(_,c) return c==';' end) or fail(origin,'Expected a macro statement semicolon')
  end
  -- Skip SAS session configuration before expanding paths or macro calls.
  local function configuration_statement(p)
    local after=source:match('^'..libname,p) or source:match('^'..options_stmt,p)
    if not after then return end
    local arg=space(source,after)
    while source:sub(arg,arg+1)=='/*' do arg=space(source,opaque(source,arg)) end
    -- Preserve assignments to variables named LIBNAME or OPTIONS.
    if not source:match('^[%a_&%%]',arg) then return end
    return semicolon(arg,p)+1,arg
  end
  local function arguments(s,p,origin)
    local fields={}
    local after=p+1
    repeat
      local stop=locate_delimiter(s,after,function(_,c) return c==',' or c==')' end)
      if not stop then fail(origin+p-1,'Unclosed macro argument list') end
      local start=math.min(space(s,after),stop)
      fields[#fields+1]={text=trim(s:sub(start,stop-1)),p=origin+start-1}
      after=stop+1
    until s:sub(after-1,after-1)==')'
    return fields,after
  end
  local parse_range, parse_directive
  local function body(start,p,ending)
    local nodes,last,closing=parse_range(p,ending,false)
    if closing~=ending then fail(start,'Expected %'..ending:lower()) end
    local _,arg=command(source,last)
    local finish=semicolon(arg,last)
    return nodes,finish+1,trim(source:sub(arg,finish-1))
  end
  parse_directive=function(p,name,arg)
    local node={kind=name,p=p}
    if name=='IF' then
      local boundary=locate_delimiter(source,arg,function(q,c)
        local word=c=='%' and command(source,q)
        return word and word:upper()=='THEN'
      end)
      if not boundary then fail(p,'Expected %then after %if') end
      node.value=source:sub(arg,boundary-1)
      node.value_start=arg
      local _,after=command(source,boundary)
      node.yes,after=parse_range(space(source,after),nil,true)
      local word,next_arg=command(source,space(source,after))
      if word and word:upper()=='ELSE' then node.no,after=parse_range(space(source,next_arg),nil,true) end
      return node,after
    end
    local finish=semicolon(arg,p)
    node.value=trim(source:sub(arg,finish-1))
    node.value_start=space(source,arg)
    local after=finish+1
    if name=='DO' or name=='MACRO' then
      local closing
      node.body,after,closing=body(p,after,name=='DO' and 'END' or 'MEND')
      node.closing=closing
    elseif name~='LET' and name~='LOCAL' and name~='GLOBAL' and name~='INCLUDE' and name~='PUT' then
      fail(p,'Unexpected %'..name:lower())
    end
    return node,after
  end
  parse_range=function(start,ending,single)
    local nodes={}
    local p,mark,beginning,sql=start,start,true,false
    local function copy(to)
      if to>mark then nodes[#nodes+1]={kind='TEXT',p=mark,after=to,expand=true} end
    end
    local function protect(to)
      copy(p)
      nodes[#nodes+1]={kind='TEXT',p=p,after=to}
      p,mark=to,to
    end
    while p<=n do
      local c=source:sub(p,p)
      local word,arg=command(source,p)
      if not word and sql_run and beginning and c=='%' then
        word,arg=source:match('^%%%s+([Ll][Ee][Tt])%f[%s]()',p)
      end
      local raw
      if beginning and c:match('[cCdD]') then
        local _,after=lpeg.match(raw_region,source,p)
        raw=after
      end
      local q=opaque(source,p)
      local config_end,arg_start
      if pyspark and beginning and (c=='o' or c=='O' or not sql and (c=='l' or c=='L')) then
        config_end,arg_start=configuration_statement(p)
      end
      if config_end then
        copy(p)
        nodes[#nodes+1]={kind=(c=='l' or c=='L') and 'LIBNAME' or 'OPTIONS',
          p=p,arg=arg_start,after=config_end}
        if single then return nodes,config_end end
        p,mark=config_end,config_end
      elseif raw then protect(raw)
      elseif sql and source:sub(p,p+1)=='--' then protect(source:find('[\r\n]',p+2) or n+1)
      elseif q then
        if c=='"' then p=q; beginning=false
        else protect(q); if c=="'" then beginning=false end end
      elseif beginning and c=='*' then
        protect((source:find(';',p+1,true) or n)+1)
      elseif word then
        local name=word:upper()
        if name==ending then copy(p); return nodes,p,name end
        if reserved[name] then fail(p,'Unexpected %'..word) end
        local opening=space(source,arg)
        if functions[name] then
          if source:sub(opening,opening)~='(' then fail(p,'Expected parentheses after %'..word) end
          local _,after=arguments(source,opening,1)
          local delimiter=space(source,after)
          if pyspark and beginning and source:sub(delimiter,delimiter)==';' then
            copy(p)
            nodes[#nodes+1]={kind='BUILTIN_STATEMENT',p=p,after=after,delimiter=delimiter}
            if single then return nodes,delimiter+1 end
            p,mark=delimiter+1,delimiter+1
          else p,beginning=after,false end
        else
          copy(p)
          local after,node
          if directives[name] then node,after=parse_directive(p,name,arg)
          else
            local params={}
            after=arg
            if source:sub(opening,opening)=='(' then
              params,after=arguments(source,opening,1)
              if #params==1 and params[1].text=='' then params={} end
            end
            node={kind='CALL',p=p,name=name,params=params,after=after,statement=beginning,
              parentheses=source:sub(opening,opening)=='('}
            local delimiter=space(source,after)
            node.terminated=source:sub(delimiter,delimiter)==';'
            -- A zero-argument subcall may end immediately before %MEND,
            -- another macro, or the next DATA/PROC step without a semicolon.
            local following=source:match('^('..identifier..')',delimiter)
            node.bare_call=beginning and (delimiter>n or source:sub(delimiter,delimiter)=='%' or
              following and (following:upper()=='DATA' or following:upper()=='PROC'))
            if beginning and node.terminated then after=delimiter+1 end
          end
          nodes[#nodes+1]=node
          if single and (beginning or directives[name]) then return nodes,after end
          p,mark=after,after
        end
      elseif c==';' then
        p=p+1
        if single then copy(p); return nodes,p end
        beginning=true
      elseif c:match('%s') then p=p+1
      else
        local token,after=source:match('^('..identifier..')()',p)
        if beginning and token and token:upper()=='PROC' then
          sql=(source:match('^('..identifier..')',space(source,after)) or ''):upper()=='SQL'
        elseif beginning and token and (token:upper()=='QUIT' or sql_run and token:upper()=='RUN') then sql=false end
        local name,finish
        if sql and token and token:upper()=='INTO' then
          name,finish=source:match('^%s*:%s*('..identifier..')()',after)
        end
        local symputx=not sql and pyspark and token and token:upper()=='CALL' and
          source:match('^%s+[sS][yY][mM][pP][uU][tT][xX]%s*()%(',after)
        if symputx then
          local args,stop=arguments(source,symputx,1)
          copy(p)
          nodes[#nodes+1]={kind='SYMPUTX',p=p,after=stop,args=args}
          p,mark=stop,stop
        elseif name then
          copy(p)
          local last,stop=source:match('^%s*%-%s*:%s*('..identifier..')()',finish)
          finish=stop or finish
          nodes[#nodes+1]={kind='INTO',p=p,after=finish,name=name:upper(),last=last and last:upper()}
          p,mark=finish,finish
        else p=after or p+1 end
        beginning=false
      end
    end
    copy(n+1)
    if single then fail(start,'Expected a statement after macro branch') end
    return nodes,n+1
  end

  local chunks,map,definitions={}, {},{}
  local bindings,used_names=setmetatable({},{__mode='k'}),{}
  local function assign(scope,key,value,prefix)
    scope[key]=value
    if not preserve_values then return end
    bindings[scope]=bindings[scope] or {}
    if type(value)=='table' then bindings[scope][key]=nil;return end
    bindings[scope][key]={base=(prefix or '')..key:lower(),text=value}
  end
  local function binding(env,key)
    while env and rawget(env,key)==nil do env=getmetatable(env).__index end
    local item=bindings[env] and bindings[env][key]
    if item and item.text==env[key] then
      if not item.name then
        local name,i=item.base,1
        while used_names[name] do i=i+1; name=item.base..'_'..i end
        item.name=name
        used_names[name]=true
      end
      return item
    end
  end
  local size,operations,runtime_id,retained_size=0,0,0,0
  local function tick(p)
    operations=operations+1
    if operations>100000 then fail(p,'Macro expansion exceeded 100,000 operations') end
  end
  local function emit(s,p,after,direct,runtime_kind,binding)
    if s=='' then return end
    if size+#s>math.max(8*1024*1024,original_size) then fail(p,'Macro expansion exceeded the output size limit') end
    if p>original_size+1 then
      p,after=location(p,after)
      direct=false
    end
    local last=map[#map]
    if direct and not runtime_kind and last and last.direct and not last.runtime_kind and last.source_end==p then
      last.expanded_end,last.source_end=size+#s+1,after
    else
      map[#map+1]={expanded_start=size+1,expanded_end=size+#s+1,
        source_start=p,source_end=after,direct=direct,runtime_kind=runtime_kind,binding=binding}
    end
    chunks[#chunks+1]=s
    size=size+#s
  end
  -- Deferred macro results are fragments, never text to evaluate in %IF,
  -- %DO or a subsequent builtin. Keep each call once in expansion order,
  -- even when its result is forwarded through several local scopes.
  local deferred_bytes=0
  local function defer(name,values,p,after,statement,sysfunc)
    deferred_bytes=deferred_bytes+after-p
    for _,arg in ipairs(values) do
      for _,part in ipairs(type(arg)=='string' and {arg} or arg.parts) do
        deferred_bytes=deferred_bytes+(type(part)=='string' and #part or 1)
      end
    end
    if deferred_bytes>math.max(8*1024*1024,n) then fail(p,'Macro stubs exceed the output size limit') end
    map.stubs=map.stubs or {}
    local id=#map.stubs+1
    local label=sysfunc and '%sysfunc('..name..')' or '%'..name
    map.stubs[id]={name=(sysfunc and 'stub_sysfunc_' or 'stub_macro_')..name:lower(),
      label=label,args=values,statement=statement,position=size+1,
      source=source:sub(p,after-1),span=locate(p,after)}
    return {parts={{stub=id}}}
  end
  local function emit_deferred(value,p,after)
    for _,part in ipairs(value.parts) do
      if type(part)=='string' then emit(part,p,after,false)
      else
        -- A numeric token lets the parser recognize both bare and quoted
        -- references. bind_values must verify every token before lowering.
        emit('1',p,after,false)
        map[#map].macro_value={stub=part.stub,name='stub_'..part.stub,text='1'}
      end
    end
  end
  local function words(text,chars,p)
    if not chars or chars=='' then chars=scan_delimiters end
    if chars:find('[\128-\255]') then fail(p,'Macro word functions require ASCII delimiters') end
    return text:gmatch('[^'..chars:gsub('(%W)','%%%1')..']+')
  end
  local today
  local automatic_days={}
  local function day_binding(item)
    map.day_bindings=map.day_bindings or {}
    map.day_bindings[#map.day_bindings+1]=item
    return item
  end
  local function automatic_day(key,value)
    if not automatic_days[key] then assign(automatic_days,key,value) end
    local item=binding(automatic_days,key)
    item.date9=key=='SYSDATE9'
    return day_binding(item)
  end
  local function plain_day(text)
    local fn=text:lower():match('^%%sysfunc%s*%(%s*(%a+)%s*%(%s*%)%s*%)$')
    return fn=='today' or fn=='date'
  end
  local function current_day(p,finish)
    if opts and opts.batch_date then return literals.iso_date_to_days(opts.batch_date) end
    if not today then
      local now=os.date('*t')
      today=literals.sas_date_to_days(now.year,now.month,now.day)
    end
    map.today=map.today or locate(p,finish)
    map.today_calls=(map.today_calls or 0)+1
    return today
  end
  local function sysfunc(text,p,format,allow_stub,finish)
    local name,opening=text:match('^%s*('..identifier..')%s*()%(')
    if not name then fail(p,'Expected %sysfunc(function(arguments))') end
    local args,after=arguments(text,opening,p)
    if trim(text:sub(after))~='' then fail(p,'Unexpected text in %sysfunc') end
    name=name:upper()
    if name=='TODAY' or name=='DATE' then
      if #args~=1 or args[1].text~='' then fail(p,'TODAY and DATE take no arguments') end
      local date=calendar_text(current_day(p,finish),format)
      if date then return date end
    elseif name=='INTNX' then
      local days=calendar_shift(args)
      local date=days and calendar_text(days,format)
      if date then return date end
    elseif name=='MDY' and #args==3 then
      local function component(arg)
        local _,unquoted=arg.text:match([[^(['"])(.-)%1$]])
        return integer(unquoted or arg.text)
      end
      local m,d,y=component(args[1]),component(args[2]),component(args[3])
      if not y or y<1000 or y>9999 then fail(p,'%sysfunc MDY requires a four-digit year') end
      local days=literals.sas_date_to_days(y,m,d)
      if not days then return '.' end
      local date=calendar_text(days,format)
      if date then return date end
    elseif not format and name=='PUTN' and #args==2 then
      if args[1].text=='.' then return '.' end
      local days=calendar_date(args[1].text)
      local date=days and calendar_text(days,args[2].text)
      if date then return date end
    elseif not format and name=='COUNTW' and #args<=2 then
      local count=0
      for _ in words(args[1].text,args[2] and args[2].text,p) do count=count+1 end
      return tostring(count)
    end
    if allow_stub and not (name=='MDY' and #args~=3 or name=='PUTN' and #args<2) then
      local values={}
      if #args~=1 or args[1].text~='' then
        for i,arg in ipairs(args) do values[i]=arg.text end
      end
      if format then values[#values+1]=format end
      return defer(name,values,p,finish,false,true)
    end
    fail(p,'Unsupported %sysfunc call or format for '..name)
  end
  local function builtin(name,fields,p,allow_stub,finish,resolve)
    local values={}
    -- Split a nested SYSFUNC before substitution so that each unresolved
    -- argument keeps its own binding. Fully resolved calls still use the
    -- original evaluator, including commas supplied by a macro variable.
    local first=fields[1]
    local fn,opening
    if name=='SYSFUNC' and allow_stub and #fields<=2 and first.text:find('[&%%]') then
      fn,opening=first.text:match('^('..identifier..')%s*()%(')
    end
    if fn then
      local args,after=arguments(first.text,opening,first.p)
      if trim(first.text:sub(after))~='' then fail(p,'Unexpected text in %sysfunc') end
      local deferred=false
      for i,arg in ipairs(args) do
        values[i]=resolve(arg)
        if type(values[i])=='table' then deferred=true end
      end
      local format=fields[2] and resolve(fields[2])
      if deferred or type(format)=='table' then
        if #values==1 and values[1]=='' then values={} end
        if format then values[#values+1]=format end
        return defer(fn:upper(),values,p,finish,false,true)
      end
      return sysfunc(fn..'('..table.concat(values,',')..')',p,format,allow_stub,finish)
    end
    for i,field in ipairs(fields) do values[i]=resolve(field) end
    local expected=name=='SCAN' and (#values==2 or #values==3) or name~='SCAN' and #values==1
      or (name=='SYSFUNC' or name=='SYSEVALF') and #values==2
    if not expected then fail(p,'Invalid argument count for %'..name:lower()) end
    for _,arg in ipairs(values) do
      if type(arg)=='table' then return defer(name,values,p,finish,false) end
    end
    if name=='LENGTH' then return tostring(#values[1]) end
    if name=='UPCASE' then return values[1]:upper() end
    if name=='LOWCASE' then return values[1]:lower() end
    if name=='STR' then return values[1] end
    if name=='SYSEVALF' then
      local a,op,b=values[1]:match('^(.-)%s*([<>%^~]?=)%s*(.-)$')
      if not op then a,op,b=values[1]:match('^(.-)%s*([<>])%s*(.-)$') end
      local result=arithmetic(a or values[1],p,fail,true)
      if op then
        local rhs=arithmetic(b,p,fail,true)
        local truth=({['=']=result==rhs,['^=']=result~=rhs,['~=']=result~=rhs,
          ['<']=result<rhs,['>']=result>rhs,['<=']=result<=rhs,['>=']=result>=rhs})[op]
        result=truth and 1 or 0
      end
      if values[2] then
        local mode=values[2]:upper()
        if mode=='BOOLEAN' then return result==0 and '0' or '1'
        elseif mode=='CEIL' then result=math.ceil(result)
        elseif mode=='FLOOR' then result=math.floor(result)
        elseif mode=='INTEGER' then result=math.modf(result)
        else fail(p,'Unsupported %sysevalf conversion') end
      end
      return ('%.15g'):format(result)
    end
    if name=='EVAL' then return tostring(arithmetic(values[1],p,fail)) end
    if name=='SYSFUNC' then return sysfunc(values[1],p,values[2],allow_stub,finish) end
    local index=arithmetic(values[2],p,fail)
    if index==0 then return '' end
    local found={}
    for word in words(values[1],values[3],p) do
      found[#found+1]=word
      if #found==index then return word end
    end
    return found[#found+1+index] or ''
  end
  -- Preserve the source of direct %SCAN assignments, separately from the
  -- expanded text required for semantic analysis and the output manifest.
  local active_loop,active_call
  local function scan_origin(value,env,text)
    local list,index=value:upper():match('^%%SCAN%s*%(%s*&('..identifier..')%.?%s*,%s*&('..identifier..')%.?%s*%)$')
    if not list or not env[list] then return end
    local loop=active_loop
    if not loop.list then
      local field=binding(env,list)
      if not field or type(field.text)~='string' then return end
      loop.list=field.name
      loop.words={}
      for word in words(field.text) do loop.words[#loop.words+1]=word end
    end
    if not binding(env,list) or binding(env,list).name~=loop.list or
        tonumber(env[index])~=loop.iteration or loop.words[loop.iteration]~=text then
      loop.invalid=true
      return
    end
    return {loop=loop.id,macro=active_call,list=loop.list,position=loop.iteration,count=#loop.words}
  end
  local function substitute(s,env,origin,write,depth,probe)
    depth=depth or 0
    if depth>32 then fail(origin,'Macro function nesting exceeded 32') end
    local out,p,deferred={},1,false
    local function append(value,a,b,direct)
      if type(value)=='table' then
        if not value.parts then
          if not write then fail(origin+a-1,'A runtime macro variable cannot be used in a compile-time macro expression') end
          if value.range then
            local index=value.id-value.range.binding+1
            if index>(value.range.required or 0) then
              value.range.required=index
              value.range.required_name=value.name
            end
          end
          local text='__sas_runtime_macro_'..value.id
          emit(text,origin+a-1,origin+b-1,false,'reference',value.id)
          map[#map].macro_value={runtime=value.id,text=text}
          map.runtime=true
        elseif probe then fail(origin+a-1,'Unresolved configuration value')
        elseif write then emit_deferred(value,origin+a-1,origin+b-1)
        else
          deferred=true
          for _,part in ipairs(value.parts) do
            tick(origin+a-1)
            out[#out+1]=part
          end
        end
      elseif write then emit(value,origin+a-1,origin+b-1,direct)
      elseif value~='' then out[#out+1]=value end
    end
    while p<=#s do
      local a=s:find('[&%%]',p)
      if not a then append(s:sub(p),p,#s+1,true); break end
      append(s:sub(p,a-1),p,a,true)
      local b=a+1
      local value,ref,scan
      if s:sub(a,a)=='&' then
        local key,after=s:match('^&('..identifier..')()',a)
        if s:sub(a+1,a+1)=='&' then
          local prefix,index,stop=s:match('^&&('..identifier..')&('..identifier..')()',a)
          local suffix=index and env[index:upper()]
          if type(suffix)~='string' or not suffix:match('^[%w_]+$') then
            fail(origin+a-1,'Expected &&prefix&index with a compile-time name suffix')
          end
          local item=retain and binding(env,index:upper())
          if item then item.structural=true end
          key,after=prefix..suffix,stop
        end
        if key then
          value=env[key:upper()]
          if value==nil and key:upper()=='SYSDATE9' then
            value=calendar_text(current_day(origin+a-1,origin+after-1),'DATE9.')
            if map.today and write and preserve_values and sql_run then
              ref=automatic_day('SYSDATE9',value)
            end
          else
            if value==nil then fail(origin+a-1,'Undefined macro variable &'..key) end
            if preserve_values and write then ref=binding(env,key:upper()) end
            if (retain or map.day_bindings) and not write and not probe and type(value)=='string' then
              local item=binding(env,key:upper())
              if item then item.structural=true end
            end
          end
          b=s:sub(after,after)=='.' and after+1 or after
        end
      else
        local word,after=command(s,a)
        local builtin_call=word and functions[word:upper()]
        local allow_stub=pyspark and not probe
        local opening=word and space(s,after)
        local has_args=word and s:sub(opening,opening)=='('
        if builtin_call or allow_stub and has_args then
          local call_pos=origin+a-1
          tick(call_pos)
          if not has_args then fail(call_pos,'Expected parentheses after %'..word) end
          local fields
          fields,b=arguments(s,opening,origin)
          if word:upper()=='STR' then
            fields={{text=s:sub(opening+1,b-2),p=origin+opening}}
          end
          local function resolve(field) return substitute(field.text,env,field.p,false,depth+1,probe) end
          if builtin_call then
            value=builtin(word:upper(),fields,call_pos,allow_stub,origin+b-1,resolve)
            if map.today and write and preserve_values and sql_run and plain_day(s:sub(a,b-1)) then
              ref=automatic_day('TODAY',value)
            end
          else
            local values={}
            for i,field in ipairs(fields) do values[i]=resolve(field) end
            if #values==1 and values[1]=='' then values={} end
            value=defer(word:upper(),values,call_pos,origin+b-1,false)
          end
          if write and preserve_lists and active_loop and active_call and word:upper()=='SCAN' and type(value)=='string' then
            scan=scan_origin(s:sub(a,b-1),env,value)
          end
        elseif has_args and not write then
          fail(origin+a-1,'Unsupported macro function %'..word)
        elseif word and allow_stub and not write and a==1 and after==#s+1 then
          b=after
          value=defer(word:upper(),{},origin,origin+b-1,false)
        end
      end
      append(value or s:sub(a,a),a,b,value==nil)
      if ref and value~='' then map[#map].macro_value=ref end
      if scan and value~='' then map[#map].scan=scan end
      p=b
    end
    return deferred and {parts=out} or table.concat(out)
  end
  local operators={
    ['=']=function(a,b) return a==b end, ['^=']=function(a,b) return a~=b end,
    ['~=']=function(a,b) return a~=b end, ['<']=function(a,b) return a<b end,
    ['>']=function(a,b) return a>b end, ['<=']=function(a,b) return a<=b end,
    ['>=']=function(a,b) return a>=b end,
  }
  local aliases={EQ='=',NE='^=',LT='<',GT='>',LE='<=',GE='>='}
  local function condition(s,p)
    if type(s)=='table' then fail(p,'A macro stub cannot decide which SAS statements to expand') end
    s=trim(s)
    local number=integer(s)
    if number then return number~=0 end
    local a,op,b=s:match('^(.-)%s*([<>%^~]?=)%s*(.-)$')
    if not op then a,op,b=s:match('^(.-)%s*([<>])%s*(.-)$') end
    if not op then
      a,op,b=s:match('^(.-)%s+(%a%a)%s+(.-)$')
      op=op and aliases[op:upper()]
    end
    if not op then fail(p,'Macro condition requires integer truth or one scalar comparison') end
    local x,y=integer(a),integer(b)
    if x and y then return operators[op](x,y) end
    return operators[op](a,b)
  end
  local function assignment(s,p)
    local name,start,value=s:match('^('..identifier..')%s*=%s*()(.-)%s*$')
    if not name then fail(p,'Expected a macro name and value') end
    return name:upper(),value,p+start-1
  end
  local function symbol_table(env,key)
    local scope=env
    while scope do
      if rawget(scope,key)~=nil then return scope end
      local parent=getmetatable(scope)
      scope=parent and parent.__index
    end
    return env
  end
  local function bound_calendar(base)
    local date=base.mdy or base.sys_mdy or base.derived or base.calendar
    if not date and base.text:match([[^['"]%d%d?%a%a%a%d%d%d%d['"][Dd]$]]) then
      local parsed,issues=literals.scan(base.text,1)
      if parsed and parsed.kind=='date' and #issues==0 then
        date={year=parsed.year,month=parsed.month,day=parsed.day,days=parsed.value}
        base.calendar=date
      end
    end
    return date
  end
  -- Recognize a bounded set of driver date expressions before substitution
  -- flattens their dependencies. Preserve the exact binding across reassignments.
  local function derived_date(value,env)
    local text=value:lower()
    local ref='%s*%(%s*&('..identifier..')%.?%s*%)'
    local key,day,year_key=text:match('^mdy%s*%(%s*month'..ref..'%s*,%s*(%d%d?)%s*,%s*year'..ref..'%s*%)$')
    local shift
    if key then
      if key~=year_key then return end
      day=tonumber(day)
    else
      local unit_quote,align_quote,alignment
      unit_quote,key,shift,align_quote,alignment=text:match(
        [[^intnx%s*%(%s*(['"])months?%1%s*,%s*&([%a_][%w_]*)%.?%s*,%s*([+-]?%d+)%s*,%s*(['"])(%a+)%4%s*%)$]])
      if not unit_quote or not ({same=true,sameday=true,s=true})[alignment] then return end
      shift=integer(shift)
      if not shift or math.abs(shift)>120000 then return end
    end
    key=key:upper()
    local base=env[key] and binding(env,key)
    if not base or not base.declared then return end
    local date=bound_calendar(base)
    local y,m,d
    if date then y,m,d=date.year,date.month,date.day
    elseif base.text:match('^%-?%d+$') and math.abs(tonumber(base.text))<4000000 then
      y,m,d=literals.days_to_ymd(tonumber(base.text))
    else return end
    if shift then
      local month=m-1+shift
      y,m=y+month//12,month%12+1
      while d>28 and not literals.sas_date_to_days(y,m,d) do d=d-1 end
    else d=day end
    local days=literals.sas_date_to_days(y,m,d)
    if not days then return end
    return {base=base.name,day=d,month=m,year=y,days=days,shift=shift},base
  end
  -- Capture exact LET bindings before a reassignment replaces the old one.
  -- Only direct aliases and whole MDY components have an unambiguous
  -- driver representation. Leave other textual substitutions structural.
  local function date_inputs(value,env)
    local function lookup(token)
      local key=token:match('^&('..identifier..')%.?$')
      if not key then return end
      key=key:upper()
      local base=type(env[key])=='string' and binding(env,key)
      if base and base.declared then return base end
    end
    local alias=lookup(value)
    if alias and bound_calendar(alias) then
      return {alias=alias.name},{alias}
    end
    local text=value:lower()
    local inner=text:match('^%%sysfunc%s*%(%s*(mdy%s*%b())%s*%)$')
    local m,d,y=(inner or text):match('^mdy%s*%(%s*([^,]+)%s*,%s*([^,]+)%s*,%s*([^,]+)%s*%)$')
    if not y then return end
    local parts,inputs={},{}
    for i,token in ipairs{m,d,y} do
      token=trim(token)
      local base=lookup(token)
      if base and base.text:match('^%d+$') then
        parts[i]=base.name
        inputs[#inputs+1]=base
      elseif token:match('^%d+$') then parts[i]=tonumber(token)
      else return end
    end
    if #inputs>0 then return {parts=parts},inputs end
  end
  -- Configuration is optional. Probe the active scope without emitting
  -- code or turning retained macro values into structural parameters.
  local function resolve_config(text,env,pos)
    if not text:find('[&%%]') then return text end
    local ok,value=pcall(substitute,text,env,pos,false,0,true)
    if not ok then
      if type(value)=='table' and value.macro_error then return end
      error(value,0)
    end
    if not value:find('[&%%]') then return value end
  end
  -- A macro can execute the same LIBNAME statement with different paths.
  -- Identify groups by resolved directory, never by source position.
  local paths,groups,count={},{},0
  local function library(node,env)
    local token,pos=source:match('^(%S+)%s+()',node.arg)
    local ref=token and pos<node.after and resolve_config(token,env,node.arg)
    if not ref or not ref:match('^'..identifier..'$') or ref:lower()=='_all_' then
      for name in pairs(groups) do groups[name]=false end
      return
    end
    ref=ref:lower()
    local raw=trim(source:sub(pos,node.after-2))
    -- Single-quoted SAS strings are literal. A variable can also supply
    -- the complete quoted path, including its delimiters.
    if raw:sub(1,1)~="'" then raw=resolve_config(raw,env,pos) or '' end
    local quote=raw:sub(1,1)
    local group=false
    if (quote=="'" or quote=='"') and opaque(raw,1)==#raw+1 and raw:sub(-1)==quote then
      local path=raw:sub(2,-2):gsub(quote..quote,quote):gsub('/+$','')
      if path~='' or raw:sub(2,-2)=='/' then
        if not paths[path] then
          count=count+1
          paths[path]=count
        end
        group=paths[path]
      end
    end
    if groups[ref]~=nil and groups[ref]~=group then group=false end
    groups[ref]=group
    -- Only a resolved directory binding can be replaced by an explicitly
    -- selected permanent Spark schema. Never accept engine options this way.
    return group and ref~='work' and ref~='temp' and opts and opts.spark_schema
  end
  local function execute(nodes,env,depth)
    if depth>32 then fail(nodes[1] and nodes[1].p or 1,'Macro call or block nesting exceeded 32') end
    for _,node in ipairs(nodes) do
      local k,p=node.kind,node.p
      tick(p)
      if k=='TEXT' then
        local s=source:sub(p,node.after-1)
        if node.expand then substitute(s,env,p,true) else emit(s,p,node.after,true) end
      elseif k=='BUILTIN_STATEMENT' then
        local value=substitute(source:sub(p,node.after-1),env,p)
        if type(value)=='table' then
          map.stubs[value.parts[1].stub].statement=true
        else
          emit(value,p,node.after,false)
          emit(source:sub(node.after,node.delimiter),node.after,node.delimiter+1,true)
        end
      elseif k=='LIBNAME' or k=='OPTIONS' then
        local schema=k=='LIBNAME' and library(node,env)
        -- Report only executed statements, once per source location. Do not
        -- echo paths, credentials, macro text or option values.
        if not node.reported or (node.reported.code=='SAS-LIBNAME-MAPPED' and not schema) then
          map.ignored=map.ignored or {}
          local message=schema and
            ('Using Spark schema '..schema..' for this LIBNAME. The SAS directory is not a storage location in Spark.') or
            k=='LIBNAME' and
            'PySpark ignores LIBNAME paths and engines. Check Spark catalog mappings.' or
            'PySpark ignores this OPTIONS statement, including any row limits or date settings. Use dataset options and --yearcutoff.'
          if not node.reported then
            node.reported={span=locate(p,node.after)}
            map.ignored[#map.ignored+1]=node.reported
          end
          node.reported.code=schema and 'SAS-LIBNAME-MAPPED' or 'SAS-'..k..'-IGNORED'
          node.reported.severity=schema and 'info' or 'warning'
          node.reported.message=message
        end
      elseif k=='SYMPUTX' then
        local args=node.args
        local target=args[1] and args[1].text
        if target and target:sub(1,1)=='"' then target=substitute(target,env,args[1].p) end
        local _,key
        if type(target)=='string' then _,key=target:match([[^(['"])%s*([%a_][%w_]*)%s*%1$]]) end
        local scope=args[3] and args[3].text:upper():match([[^['"]([GLF])['"]$]])
        if not key or #args<2 or #args>3 or #args==3 and not scope then
          fail(p,'CALL SYMPUTX requires a quoted macro name, a value and optional G, L or F scope')
        end
        key=key:upper()
        local dest=scope=='L' and env or symbol_table(env,key)
        if scope=='G' then while getmetatable(dest) do dest=getmetatable(dest).__index end end
        -- Keep the call's first token as a distinct source-map entry so
        -- the parser can attach the binding to this invocation only.
        runtime_id=runtime_id+1
        emit(source:sub(p,p+3),p,p+4,true,'symputx',runtime_id)
        local start,at=p+4,p+4
        while at<node.after do
          local finish=opaque(source,at)
          if finish and source:sub(at,at)~='"' then
            substitute(source:sub(start,at-1),env,start,true)
            emit(source:sub(at,finish-1),at,finish,true)
            start=finish
          end
          at=finish or at+1
        end
        substitute(source:sub(start,node.after-1),env,start,true)
        dest[key]={id=runtime_id}
      elseif k=='INTO' then
        runtime_id=runtime_id+1
        emit(source:sub(p,node.after-1),p,node.after,true,'into',runtime_id)
        if node.last then
          local prefix,a=node.name:match('^(.-)(%d+)$')
          local tail,b=node.last:match('^(.-)(%d+)$')
          local first,last=integer(a),integer(b)
          if not first or not last or prefix~=tail or first>last or last-first>=10000 or #a>32 or #b>32 then
            fail(p,'Expected an ascending INTO :name1-:nameN range of at most 10000 names')
          end
          local width=a:match('^0%d') and #a or 1
          map[#map].range=last-first+1
          for i=first,last do
            tick(p)
            local key=prefix..('%0'..width..'d'):format(i)
            symbol_table(env,key)[key]={id=runtime_id,name=key,range=map[#map]}
            if i<last then runtime_id=runtime_id+1 end
          end
        else
          symbol_table(env,node.name)[node.name]={id=runtime_id}
        end
      elseif k=='LET' then
        local key,value,start=assignment(node.value,node.value_start)
        local scope=symbol_table(env,key)
        local derived,base,link,inputs
        if retain and sql_run and value:find('&',1,true) then
          derived,base=derived_date(value,env)
          if not derived then link,inputs=date_inputs(value,env) end
        end
        local structural=base and base.structural
        local previous={}
        for _,input in ipairs(inputs or {}) do previous[input]=input.structural or false end
        local before=map.today_calls
        assign(scope,key,substitute(value,env,start))
        -- Only an unformatted, standalone TODAY()/DATE() can become a
        -- scalar day-count parameter without re-expanding the program.
        if preserve_values and sql_run and map.today_calls~=before and plain_day(value) then
          day_binding(bindings[scope][key])
        end
        if base then
          base.structural=structural
          base.date_source=true
        end
        if retain and type(scope[key])=='string' then
          map.lets=map.lets or {}
          local item=binding(scope,key)
          retained_size=retained_size+#item.text
          if retained_size>math.max(8*1024*1024,n) then fail(p,'Retained macro values exceed the output size limit') end
          item.declared=true
          item.derived=derived
          item.mdy=literal_mdy(item.text)
          local inner=value:lower():match('^%%sysfunc%s*%(%s*(mdy%s*%b())%s*%)$')
          if inner then
            if link and link.parts and tonumber(item.text) then
              local y,m,d=literals.days_to_ymd(tonumber(item.text))
              if y then item.sys_mdy={year=y,month=m,day=d} end
            else item.sys_mdy=literal_mdy(inner) end
          end
          if link then
            if link.alias then
              local original=inputs[1]
              item.calendar,item.sys_mdy=original.calendar,original.sys_mdy
              if original.derived then item.derived={base=original.name,alias=true,days=original.derived.days,
                year=original.derived.year,month=original.derived.month,day=original.derived.day} end
            end
            if item.mdy or item.sys_mdy or item.calendar or item.derived then
              for input,frozen in pairs(previous) do
                input.structural,input.date_source=frozen,true
              end
              if not item.derived then item.date_link=link end
            end
          end
          map.lets[#map.lets+1]=item
        end
        if preserve_lists and active_loop and active_call and type(scope[key])=='string' then
          bindings[scope][key].scan=scan_origin(value,env,scope[key])
        end
      elseif k=='PUT' then
        local message=substitute(node.value,env,node.value_start)
        if type(message)~='string' or message:upper():match('^_%a+_$') then
          fail(p,'%put accepts compile-time text only')
        end
        map.messages=map.messages or {}
        map.messages[#map.messages+1]={code='MACRO-PUT',severity='info',span=locate(p,node.value_start+#node.value),
          message=message:gsub('[%c]',' ')}
      elseif k=='INCLUDE' then
        local path=node.value:match([[^'(.-)'$]])
        if not path then
          local double=node.value:match([[^"(.-)"$]])
          if double then path=substitute(double,env,node.value_start+1) end
        end
        if type(path)~='string' or path=='' or path:find('[%c]') then
          fail(p,'Expected %include with one quoted local file')
        end
        if not opts or not opts.include_resolver then
          fail(p,'%include requires an include_resolver or a CLI source file')
        end
        -- Parse only executed includes. Keep their bytes available to
        -- definitions invoked later and report locations at the include site.
        local a,b,parent=location(p,node.value_start+#node.value)
        local content,key=opts.include_resolver(path,parent)
        if not content then fail(p,'Cannot include '..path..': '..tostring(key or 'file unavailable')) end
        key=key or path
        if active_includes[key] then fail(p,'Recursive %include of '..path) end
        if #includes>=1024 or n+#content+1-original_size>8*1024*1024 then
          fail(p,'Included sources exceed 1024 expansions or 8 MiB')
        end
        local start=n+2
        includes[#includes+1]={first=start,p=a,after=b,path=key}
        source=source..'\n'..content
        n=#source
        active_includes[key]=true
        execute(parse_range(start),env,depth+1)
        active_includes[key]=nil
      elseif k=='LOCAL' or k=='GLOBAL' then
        local scope=env
        if k=='LOCAL' and not getmetatable(scope) then fail(p,'%local is allowed only inside a macro') end
        if k=='GLOBAL' then while getmetatable(scope) do scope=getmetatable(scope).__index end end
        if node.value=='' then fail(p,'Expected at least one macro variable name after %'..k:lower()) end
        for variable in node.value:gmatch('%S+') do
          if not variable:match('^'..identifier..'$') then fail(p,'Expected macro variable names after %'..k:lower()) end
          local key=variable:upper()
          if rawget(scope,key)==nil then scope[key]='' end
        end
      elseif k=='IF' then
        local result=condition(substitute(node.value,env,node.value_start),p)
        execute(result and node.yes or (node.no or {}),env,depth+1)
      elseif k=='DO' then
        if node.closing~='' then fail(p,'Expected a bare %end') end
        local predicate_start,predicate=node.value:match('^%%[wW][hH][iI][lL][eE]%s*%(()(.*)%)$')
        local until_start,until_test=node.value:match('^%%[uU][nN][tT][iI][lL]%s*%(()(.*)%)$')
        local parent=active_loop
        local function iteration()
          if preserve_lists then
            if active_loop==parent then
              map.loops=map.loops or {}
              active_loop={id=#map.loops+1,iteration=0}
              map.loops[active_loop.id]=active_loop
            end
            active_loop.iteration=active_loop.iteration+1
          end
          execute(node.body,env,depth+1)
        end
        if node.value=='' then execute(node.body,env,depth+1)
        elseif until_test then
          local origin=node.value_start+until_start-1
          repeat
            tick(p)
            iteration()
          until condition(substitute(until_test,env,origin),p)
        elseif predicate then
          local origin=node.value_start+predicate_start-1
          while condition(substitute(predicate,env,origin),p) do
            tick(p)
            iteration()
          end
        else
          local key,value,start=assignment(node.value,node.value_start)
          local a,after,b=value:match('^(.-)%s+%%[tT][oO]%s+()(.+)$')
          if not a then fail(p,'Expected %do name=start %to stop with optional %by') end
          local stop,by,step=b:match('^(.-)%s+%%[bB][yY]%s+()(.+)$')
          local first=integer(substitute(a,env,start))
          local last=integer(substitute(stop or b,env,start+after-1))
          local increment=1
          if step then increment=integer(substitute(step,env,start+after+by-2)) end
          if not first or not last or not increment or increment==0 then fail(p,'Macro loop bounds and step must be integers with a nonzero step') end
          if math.abs((last-first)/increment)>100000 then fail(p,'Macro loop exceeded the iteration limit') end
          local i=first
          local scope=symbol_table(env,key)
          while (increment>0 and i<=last) or (increment<0 and i>=last) do
            if bindings[scope] then bindings[scope][key]=nil end
            scope[key]=tostring(i)
            tick(p)
            iteration()
            i=i+increment
          end
          scope[key]=tostring(i)
        end
        active_loop=parent
      elseif k=='MACRO' then
        local name,opening=node.value:match('^('..identifier..')%s*()%(')
        name=name or node.value:match('^('..identifier..')$')
        if not name or (node.closing~='' and node.closing:upper()~=name:upper()) then fail(p,'Invalid %macro header or mismatched %mend') end
        local definition={body=node.body,params={},keys={}}
        if opening then
          local params,after=arguments(node.value,opening,node.value_start)
          if after~=#node.value+1 then fail(p,'Invalid %macro header') end
          if #params==1 and params[1].text=='' then params={} end
          for _,field in ipairs(params) do
            local key,default,origin=field.text:match('^('..identifier..')$'),nil,field.p
            if not key then key,default,origin=assignment(field.text,field.p) end
            key=key:upper()
            if definition.keys[key] then fail(p,'Duplicate macro parameter '..key) end
            local param={key=key,default=default,p=origin}
            definition.keys[key]=param
            definition.params[#definition.params+1]=param
          end
        end
        definitions[name:upper()]=definition
      elseif not definitions[node.name] then
        if not pyspark or not (node.parentheses or node.terminated or node.bare_call) then
          fail(p,'Unknown macro %'..node.name)
        end
        local values={}
        for i,arg in ipairs(node.params) do values[i]=substitute(arg.text,env,arg.p) end
        local value=defer(node.name,values,p,node.after,node.statement)
        if not node.statement then emit_deferred(value,p,node.after) end
      else
        local definition=definitions[node.name]
        local scope=setmetatable({}, {__index=env})
        local position=1
        for _,argument in ipairs(node.params) do
          local key,offset,value=argument.text:match('^('..identifier..')%s*=%s*()(.*)$')
          local param
          if key then param=definition.keys[key:upper()]
          else
            param=definition.params[position]
            position=position+1
          end
          if not param or rawget(scope,param.key)~=nil then fail(p,'Unknown, duplicate, or excess macro argument') end
          local actual=value or argument.text
          assign(scope,param.key,substitute(actual,env,argument.p+(offset or 1)-1),node.name:lower()..'_')
          local forwarded=preserve_values and actual:match('^&('..identifier..')%.?$')
          if forwarded then
            bindings[scope][param.key]=binding(env,forwarded:upper()) or bindings[scope][param.key]
          end
        end
        for _,param in ipairs(definition.params) do
          if rawget(scope,param.key)==nil then
            assign(scope,param.key,substitute(param.default or '',env,param.p),node.name:lower()..'_')
          end
        end
        local start=size+1
        local parent_call=active_call
        active_call=node.name:lower()
        execute(definition.body,scope,depth+1)
        active_call=parent_call
        if preserve_values then
          map.calls=map.calls or {}
          map.calls[#map.calls+1]={first=start,last=size+1,name=node.name:lower()}
        end
      end
    end
  end
  local depth=0
  -- Protect the parser itself from excessively nested macro definitions.
  local parse=parse_range
  parse_range=function(...)
    depth=depth+1
    if depth>32 then fail((...), 'Macro block nesting exceeded 32') end
    local nodes,pos,closing=parse(...)
    depth=depth-1
    return nodes,pos,closing
  end
  local ok,issue=pcall(function() execute(parse_range(1),{},0) end)
  if not ok then
    if type(issue)~='table' or not issue.macro_error then error(issue,0) end
    issue.macro_error=nil
    return nil,nil,{issue}
  end
  if next(groups) then map.library_groups=groups end
  return table.concat(chunks),map
end

-- Match expansion intervals against parsed literal tokens before remapping their spans.
-- Only a verified list macro may also bind a table name at runtime.
local function stack_inputs(step,map,scans)
  local stmt=step.statements[1]
  if not step.span.macro_call or #step.statements~=1 or stmt.kind~='SetStatement' then return end
  local result
  for i,src in ipairs(stmt.inputs) do
    local part=scans[src.span.end_offset]
    if not part or next(src.options) or part.expanded_start<src.span.start_offset then return end
    local scan=part.scan
    local loop=map.loops[scan.loop]
    if loop.invalid or loop.iteration~=scan.count or scan.position~=i or scan.count~=#stmt.inputs then return end
    local item=loop.words[i]
    local prefix=src.raw:sub(1,#src.raw-#item)
    if not prefix:match('^[%w_]*%.?[%w_]*$') or not item:match('^[%w_]+$') then return end
    result=result or {scan=scan,prefix=prefix,items={}}
    if result.scan.loop~=scan.loop or result.prefix~=prefix then return end
    result.items[i]=item
  end
  return result
end

function M.bind_values(ast,map,expanded)
  -- Record call order before source spans are remapped. Two invocations of
  -- the same outer macro can have identical SAS line numbers.
  if map.stubs then
    local last=0
    for _,unit in ipairs(ast.steps) do
      for _,step in ipairs(unit.kind=='ProcSql' and unit.statements or {unit}) do
        while map.stubs[last+1] and map.stubs[last+1].position<step.span.end_offset do last=last+1 end
        step.span.stub_through=last
      end
    end
  end
  local complete_calls={}
  for _,call in ipairs(map.calls or {}) do
    local first=expanded:find('%S',call.first)
    if first and first<call.last then
      local tail=expanded:sub(first,call.last-1):match('%s*$')
      complete_calls[first]=complete_calls[first] or {}
      complete_calls[first][call.last-#tail]=call.name
    end
  end
  for _,step in ipairs(ast.steps or {}) do
    local at=step.span
    local calls=complete_calls[at.start_offset]
    if calls then at.macro_call=calls[at.end_offset] end
  end
  local refs,scans,components,dates={},{},{},{}
  for _,part in ipairs(map) do
    if part.scan then scans[part.expanded_end]=part end
    local item=part.macro_value
    if item then
      refs[#refs+1]=part
      if item.derived or item.calendar then dates[part.expanded_start]=part end
      if item.mdy then
        for i,key in ipairs{'month','day','year'} do
          components[part.expanded_start+item.mdy.offsets[i]-1]={
            name=item.name,text=item.text,mdy=item.mdy,component=key}
        end
      end
    end
  end
  if next(scans) then
    for _,step in ipairs(ast.steps or {}) do
      if step.kind=='DataStep' then step.span.list_inputs=stack_inputs(step,map,scans) end
    end
  end
  if #refs==0 then return end
  if map.loops then
    -- Prove that the name contains exactly one substitution, and that the
    -- same local occurs only twice (target and, verified later, predicate).
    local counts={}
    for _,part in ipairs(refs) do
      local item=part.macro_value
      counts[item]=(counts[item] or 0)+1
    end
    local next_ref=1
    for _,step in ipairs(ast.steps or {}) do
      local stmt=step.kind=='ProcSql' and #step.statements==1 and step.statements[1]
      if stmt and stmt.kind=='CreateTableAs' then
        local at=stmt.name.span
        while refs[next_ref] and refs[next_ref].expanded_start<at.start_offset do next_ref=next_ref+1 end
        local part=refs[next_ref]
        local item=part and part.macro_value
        local scan=item and item.scan
        local loop=scan and map.loops[scan.loop]
        if loop and not loop.invalid and loop.iteration==scan.count and counts[item]==2 and
            part.expanded_end<=at.end_offset and
            (not refs[next_ref+1] or refs[next_ref+1].expanded_start>=at.end_offset) then
          local prefix=expanded:sub(at.start_offset,part.expanded_start-1)
          local suffix=expanded:sub(part.expanded_end,at.end_offset-1)
          if prefix:match('^[%w_]*%.?[%w_]*$') and suffix:match('^[%w_]*$') then
            stmt.span.list_target={prefix=prefix,suffix=suffix,variable=item.name,scan=scan}
          end
        end
      end
    end
  end
  local function annotate(node)
    local first,last=node.span.start_offset,node.span.end_offset
    if components[first] and (node.kind=='number' or node.kind=='NumericLiteral') then
      node.macro_parts={components[first]}
      return
    end
    local lo,hi=1,#refs+1
    while lo<hi do
      local mid=(lo+hi)//2
      if refs[mid].expanded_start<first then lo=mid+1 else hi=mid end
    end
    local ref=refs[lo]
    if not ref or ref.expanded_start>=last then return end
    if (node.kind=='number' or node.kind=='NumericLiteral') and ref.expanded_start==first and ref.expanded_end==last then
      node.macro_parts={ref.macro_value}
      ref.bound_scalar=true
      ref.bound_stub=ref.macro_value.stub
    elseif (node.kind=='string' or node.kind=='StringLiteral') and expanded:sub(first,first)=='"' and expanded:sub(last-1,last-1)=='"' then
      local parts,pos,first_ref={},first+1,lo
      while ref and ref.expanded_start<last-1 do
        if ref.expanded_start<pos or ref.expanded_end>last-1 or ref.macro_value.text:find('"',1,true) then return end
        parts[#parts+1]=expanded:sub(pos,ref.expanded_start-1):gsub('""','"')
        parts[#parts+1]=ref.macro_value
        pos=ref.expanded_end
        lo=lo+1
        ref=refs[lo]
      end
      parts[#parts+1]=expanded:sub(pos,last-2):gsub('""','"')
      node.macro_parts=parts
      for i=first_ref,lo-1 do
        local item=refs[i].macro_value
        refs[i].bound_scalar=true
        if item.stub or item.runtime then
          refs[i].bound_stub=item.stub
          refs[i].bound_runtime=item.runtime
          -- Use the usual SAS function result width until a declaration
          -- supplies the actual destination length.
          node.stub_width=math.min(32767,(node.stub_width or #node.value)+200-#item.text)
        end
      end
    end
  end
  local seen={}
  local function visit(node)
    if type(node)~='table' or seen[node] then return end
    seen[node]=true
    if node.tag=='FunctionCall' or node.kind=='CallExpression' or node.kind=='date' or node.kind=='SasTypedLiteral' then
      local part=dates[node.span.start_offset]
      if part and part.expanded_end==node.span.end_offset then
        local item=part.macro_value
        node.date_binding={name=item.name,days=(item.derived or item.calendar).days,calendar=item.calendar~=nil}
        part.bound_date=true
        return
      end
    end
    if node.tag=='Literal' or node.kind=='NumericLiteral' or node.kind=='StringLiteral' then annotate(node); return end
    for _,child in pairs(node) do visit(child) end
  end
  visit(ast)
  -- Keep one date across the whole program. If any use controls syntax
  -- or a compile-time calculation, require an explicit batch date under
  -- fail_on_incomplete instead of mixing frozen and run-time values.
  if map.day_bindings and #map.day_bindings==map.today_calls then
    local bound={}
    for _,part in ipairs(refs) do
      local item=part.macro_value
      bound[item]=bound[item]~=false and part.bound_scalar==true
    end
    for _,item in ipairs(map.day_bindings) do
      if not bound[item] or item.structural then return end
    end
    for _,item in ipairs(map.day_bindings) do item.run_day=item.date9 and 'date9' or 'days' end
    map.today=nil
  end
end

function M.stub_diagnostics(map,source,diagnostics)
  for _,part in ipairs(map) do
    if part.macro_value and part.macro_value.stub and not part.bound_stub then
      diagnostics[#diagnostics+1]={code='MACRO-STUB-CONTEXT',severity='error',
        span=span.at(source,part.source_start,part.source_end),
        message='A macro stub can supply a numeric expression or double-quoted text. Resolve structural SAS syntax before compiling.'}
    end
  end
  local seen={}
  for _,call in ipairs(map.stubs) do
    if not seen[call.span.start_offset] then
      diagnostics[#diagnostics+1]={code='MACRO-STUB',severity='warning',span=call.span,
        message='Unsupported '..call.label..'. Implement '..call.name..' in the generated Python before running this job.'}
      seen[call.span.start_offset]=true
    end
  end
end

-- Capture name templates before remapping offsets to the original SAS.
-- A spelling shared by literal and macro references stays fixed: the Spark
-- plan no longer distinguishes those references after column resolution.
function M.retained(ast,map,expanded,schema)
  local result={values={},steps={}}
  local names
  local refs={}
  for _,part in ipairs(map) do
    local item=part.macro_value
    if item and item.declared then
      item.referenced=true
      refs[#refs+1]=part
    end
  end
  local function record(names,name,first,table_name)
    if not name or not name:match('^[%w_%.]+$') then return end
    local last=first+#name
    local prefix=''
    if table_name and schema then
      -- Only the member can be dynamic. The original library determines
      -- temporary versus permanent storage at compile time.
      local member=name:match('[^.]+$')
      if not member then return end
      first=last-#member
      name=require('sas2pyspark.semantic.symbols').spark_dataset(name,schema)
      prefix=name:sub(1,#name-#member)
    end
    local lo,hi=1,#refs+1
    while lo<hi do
      local mid=(lo+hi)//2
      if refs[mid].expanded_start<first then lo=mid+1 else hi=mid end
    end
    local parts,pos={},first
    while refs[lo] and refs[lo].expanded_start<last do
      local ref=refs[lo]
      if ref.expanded_end>last then return end
      local item=ref.macro_value
      if not item.structural then
        parts[#parts+1]=expanded:sub(pos,ref.expanded_start-1)
        parts[#parts+1]=item.name
        pos=ref.expanded_end
      end
      lo=lo+1
    end
    parts[#parts+1]=expanded:sub(pos,last-1)
    parts[1]=prefix..parts[1]
    local key=name:lower()
    local previous=names[key]
    if #parts==1 or previous==false or previous and table.concat(previous,'\0')~=table.concat(parts,'\0') then
      names[key]=false
    else
      names[key]=parts
    end
  end
  local seen={}
  local function visit(node)
    if type(node)~='table' or seen[node] then return end
    seen[node]=true
    local span=node.span
    if span and names then
      local first,last=span.start_offset,span.end_offset
      if node.kind=='DatasetRef' or node.kind=='QualifiedName' then
        record(names.tables,expanded:sub(first,last-1):match('^[%w_%.]+'),first,true)
      elseif node.tag=='VariableRef' or node.kind=='ColumnReference' then
        local name=expanded:sub(first,last-1):match('([%w_]+)$')
        if name then record(names.columns,name,last-#name) end
      elseif node.kind=='SelectItem' and node.alias then
        record(names.columns,node.alias.raw,node.alias.token_start)
      end
    end
    for key,child in pairs(node) do
      if key~='span' and key~='macro_parts' then visit(child) end
    end
  end
  -- Scope substitutions to the source statement. Identical names in other
  -- DATA steps or SQL queries must not inherit a parameter by coincidence.
  for _,unit in ipairs(ast.steps) do
    for _,step in ipairs(unit.kind=='ProcSql' and unit.statements or {unit}) do
      names={tables={},columns={}}
      visit(step)
      result.steps[#result.steps+1]=names
      step.span.let_step=#result.steps
    end
  end
  -- Textual or structural uses must keep their original expansion. Freeze
  -- their dependencies too, instead of permitting a partially updated job.
  local fixed={}
  for _,part in ipairs(refs) do
    if (part.macro_value.derived or part.macro_value.calendar) and not part.bound_date then fixed[part.macro_value.name]=true end
  end
  for i=#map.lets,1,-1 do
    local item=map.lets[i]
    if fixed[item.name] then item.structural=true end
    if item.derived and item.structural then fixed[item.derived.base]=true end
    if item.date_link and item.structural then
      for _,part in ipairs(item.date_link.parts or {item.date_link.alias}) do
        if type(part)=='string' then fixed[part]=true end
      end
    end
  end
  for _,item in ipairs(map.lets) do
    result.values[#result.values+1]={name=item.name,text=item.text,mdy=item.mdy,sys_mdy=item.sys_mdy,
      derived=item.derived,date_link=item.date_link,calendar=item.calendar,date_source=item.date_source,structural=item.structural,referenced=item.referenced}
  end
  return result
end

function M.bind_runtime_references(ast,map,source,diagnostics)
  local pending={}
  for _,part in ipairs(map) do
    if part.runtime_kind and not part.bound_runtime then pending[part.expanded_start]=part end
  end
  if not next(pending) then return end
  local seen={}
  local function visit(t)
    if type(t)~='table' or seen[t] then return end
    seen[t]=true
    local first=t.span and t.span.start_offset
    local part=pending[first]
    if part and (part.runtime_kind=='into' and t.kind=='IntoMacro' or
        part.runtime_kind=='symputx' and t.kind=='CallStatement' and t.routine.key=='symputx' or
        part.runtime_kind=='reference' and (t.tag=='VariableRef' and
        t.name.key=='__sas_runtime_macro_'..part.binding or t.kind=='ColumnReference' and
        #t.parts==1 and t.parts[1].key=='__sas_runtime_macro_'..part.binding)) then
      t.runtime_binding=part.binding
      t.runtime_count=part.range
      t.runtime_required=part.required
      t.runtime_required_name=part.required_name
      pending[first]=nil
    end
    for _,child in pairs(t) do visit(child) end
  end
  visit(ast)
  for _,part in ipairs(map) do
    if pending[part.expanded_start] then
      diagnostics[#diagnostics+1]={code='MACRO-RUNTIME',severity='error',
        message='Runtime macro variables require scalar expressions, double-quoted text or an IN list',
        span=span.at(source,part.source_start,part.source_end)}
    end
  end
end

function M.remap(value,map,source)
  local seen={}
  local locate=span.index(source)
  local function offset(p,is_end)
    local lo,hi=1,#map
    local byte=is_end and p-1 or p
    while lo<=hi do
      local i=math.floor((lo+hi)/2)
      local part=map[i]
      if byte<part.expanded_start then hi=i-1
      elseif byte>=part.expanded_end then lo=i+1
      elseif part.direct then return part.source_start+p-part.expanded_start
      else return is_end and part.source_end or part.source_start end
    end
    return #source+1
  end
  local function visit(t)
    if type(t)~='table' or seen[t] then return end
    seen[t]=true
    if t.start_offset and t.end_offset then
      local first=offset(t.start_offset,false)
      local last=t.end_offset==t.start_offset and first or offset(t.end_offset,true)
      if last<first then first,last=last,first end
      for k,v in pairs(locate(first,last)) do t[k]=v end
    else
      for _,child in pairs(t) do visit(child) end
    end
  end
  visit(value)
end

return M
