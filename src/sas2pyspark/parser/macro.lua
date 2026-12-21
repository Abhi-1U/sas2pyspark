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
local directives = {LET=true,LOCAL=true,MACRO=true,MEND=true,DO=true,END=true,IF=true,ELSE=true}
local reserved = {THEN=true,TO=true,BY=true}
local functions = {EVAL=true,LENGTH=true,SCAN=true,SYSFUNC=true}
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

local function arithmetic(s,p,fail)
  local pos=1
  local function checked(v)
    return integer(v) or fail(p,'Macro %eval integer is out of range')
  end
  local precedence={['+']=1,['-']=1,['*']=2,['/']=2}
  local expression
  expression=function(min,depth)
    pos=space(s,pos)
    if depth>32 then fail(p,'Macro %eval nesting exceeded 32') end
    local char=s:sub(pos,pos)
    local value
    if char=='(' then
      pos=pos+1
      value=expression(1,depth+1)
      if s:sub(pos,pos)~=')' then fail(p,'Expected closing parenthesis in %eval') end
      pos=pos+1
    elseif char=='+' or char=='-' then
      pos=pos+1
      value=expression(3,depth+1)
      if char=='-' then value=-value end
    else
      local digits,after=s:match('^(%d+)()',pos)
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
        if right~=0 and math.abs(value)>max_integer//math.abs(right) then
          fail(p,'Macro %eval integer is out of range')
        end
        value=value*right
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
  if pos<=#s then fail(p,'Unsupported operator in macro %eval') end
  return value
end

function M.expand(source,preserve_values,preserve_lists,retain,skip_config,sql_run)
  if not source:find('[&%%][%a_&]') and not (sql_run and source:find('%%%s+[Ll][Ee][Tt]%s')) and not source:find(':',1,true)
      and not (skip_config and (source:find(libname) or source:find(options_stmt))) then return source,{} end
  local locate=span.index(source)
  local n=#source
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
    elseif name~='LET' and name~='LOCAL' then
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
      if skip_config and beginning and (c=='o' or c=='O' or not sql and (c=='l' or c=='L')) then
        config_end,arg_start=configuration_statement(p)
      end
      if config_end then
        copy(p)
        if c=='l' or c=='L' then
          nodes[#nodes+1]={kind='LIBNAME',p=p,arg=arg_start,after=config_end}
        end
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
          p,beginning=after,false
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
            node={kind='CALL',p=p,name=name,params=params}
            local delimiter=space(source,after)
            if beginning and source:sub(delimiter,delimiter)==';' then after=delimiter+1 end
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
        if name then
          copy(p)
          nodes[#nodes+1]={kind='INTO',p=p,after=finish,name=name:upper()}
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
    if size+#s>math.max(8*1024*1024,n) then fail(p,'Macro expansion exceeded the output size limit') end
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
  local function words(text,chars,p)
    if not chars or chars=='' then chars=scan_delimiters end
    if chars:find('[\128-\255]') then fail(p,'Macro word functions require ASCII delimiters') end
    return text:gmatch('[^'..chars:gsub('(%W)','%%%1')..']+')
  end
  local function sysfunc(text,p)
    local name,opening=text:match('^%s*('..identifier..')%s*()%(')
    if not name then fail(p,'Expected %sysfunc(function(arguments))') end
    local args,after=arguments(text,opening,p)
    if trim(text:sub(after))~='' then fail(p,'Unexpected text in %sysfunc') end
    name=name:upper()
    if name=='MDY' and #args==3 then
      local function component(arg)
        local _,unquoted=arg.text:match([[^(['"])(.-)%1$]])
        return integer(unquoted or arg.text)
      end
      local m,d,y=component(args[1]),component(args[2]),component(args[3])
      if not y or y<1000 or y>9999 then fail(p,'%sysfunc MDY requires a four-digit year') end
      local days=literals.sas_date_to_days(y,m,d)
      return days and tostring(days) or '.'
    elseif name=='PUTN' and #args==2 and args[2].text:lower()=='date9.' then
      if args[1].text=='.' then return '.' end
      local days=integer(args[1].text)
      local y,m,d=literals.days_to_ymd(days)
      if not y or y<1000 or y>9999 then fail(p,'PUTN DATE9. requires a SAS date within the supported year range') end
      return ('%02d%s%04d'):format(d,months[m],y)
    elseif name=='COUNTW' and #args<=2 then
      local count=0
      for _ in words(args[1].text,args[2] and args[2].text,p) do count=count+1 end
      return tostring(count)
    end
    fail(p,'Supported %sysfunc forms are MDY(month,day,year), PUTN(value,DATE9.), and COUNTW(text[,delimiters])')
  end
  local function builtin(name,values,p)
    local expected=name=='SCAN' and (#values==2 or #values==3) or name~='SCAN' and #values==1
    if not expected then fail(p,'Invalid argument count for %'..name:lower()) end
    if name=='LENGTH' then return tostring(#values[1]) end
    if name=='EVAL' then return tostring(arithmetic(values[1],p,fail)) end
    if name=='SYSFUNC' then return sysfunc(values[1],p) end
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
    local out,p= {},1
    local function append(value,a,b,direct)
      if write then emit(value,origin+a-1,origin+b-1,direct)
      else out[#out+1]=value end
    end
    while p<=#s do
      local a=s:find('[&%%]',p)
      if not a then append(s:sub(p),p,#s+1,true); break end
      append(s:sub(p,a-1),p,a,true)
      local b=a+1
      local value,ref,scan
      if s:sub(a,a)=='&' then
        if s:sub(a+1,a+1)=='&' then fail(origin+a-1,'Indirect macro variable references are unsupported') end
        local key,after=s:match('^&('..identifier..')()',a)
        if key then
          value=env[key:upper()]
          if value==nil then fail(origin+a-1,'Undefined macro variable &'..key) end
          if preserve_values and write then ref=binding(env,key:upper()) end
          if retain and not write and not probe and type(value)=='string' then
            local item=binding(env,key:upper())
            if item then item.structural=true end
          end
          b=s:sub(after,after)=='.' and after+1 or after
        end
      else
        local word,after=command(s,a)
        if word and functions[word:upper()] then
          local call_pos=origin+a-1
          tick(call_pos)
          local first=space(s,after)
          if s:sub(first,first)~='(' then fail(call_pos,'Expected parentheses after %'..word) end
          local fields
          fields,b=arguments(s,first,origin)
          local values={}
          for i,field in ipairs(fields) do
            values[i]=substitute(field.text,env,field.p,false,depth+1,probe)
          end
          value=builtin(word:upper(),values,call_pos)
          if write and preserve_lists and active_loop and active_call and word:upper()=='SCAN' then
            scan=scan_origin(s:sub(a,b-1),env,value)
          end
        elseif word and not write and s:sub(space(s,after),space(s,after))=='(' then
          fail(origin+a-1,'Unsupported macro function %'..word)
        end
      end
      if type(value)=='table' then
        if not write then fail(origin+a-1,'A runtime macro variable cannot be used in a compile-time macro expression') end
        emit('__sas_runtime_macro_'..value.id,origin+a-1,origin+b-1,false,'reference',value.id)
      else
        append(value or s:sub(a,a),a,b,value==nil)
        if ref and value~='' then map[#map].macro_value=ref end
        if scan and value~='' then map[#map].scan=scan end
      end
      p=b
    end
    return table.concat(out)
  end
  local operators={
    ['=']=function(a,b) return a==b end, ['^=']=function(a,b) return a~=b end,
    ['~=']=function(a,b) return a~=b end, ['<']=function(a,b) return a<b end,
    ['>']=function(a,b) return a>b end, ['<=']=function(a,b) return a<=b end,
    ['>=']=function(a,b) return a>=b end,
  }
  local aliases={EQ='=',NE='^=',LT='<',GT='>',LE='<=',GE='>='}
  local function condition(s,p)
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
  end
  local function execute(nodes,env,depth)
    if depth>32 then fail(nodes[1] and nodes[1].p or 1,'Macro call or block nesting exceeded 32') end
    for _,node in ipairs(nodes) do
      local k,p=node.kind,node.p
      tick(p)
      if k=='TEXT' then
        local s=source:sub(p,node.after-1)
        if node.expand then substitute(s,env,p,true) else emit(s,p,node.after,true) end
      elseif k=='LIBNAME' then library(node,env)
      elseif k=='INTO' then
        runtime_id=runtime_id+1
        emit(source:sub(p,node.after-1),p,node.after,true,'into',runtime_id)
        symbol_table(env,node.name)[node.name]={id=runtime_id}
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
        assign(scope,key,substitute(value,env,start))
        if base then
          base.structural=structural
          base.date_source=true
        end
        if retain then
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
        if preserve_lists and active_loop and active_call then
          bindings[scope][key].scan=scan_origin(value,env,scope[key])
        end
      elseif k=='LOCAL' then
        if not getmetatable(env) then fail(p,'%local is allowed only inside a macro') end
        if node.value=='' then fail(p,'Expected at least one macro variable name after %local') end
        for variable in node.value:gmatch('%S+') do
          if not variable:match('^'..identifier..'$') then fail(p,'Expected macro variable names after %local') end
          local key=variable:upper()
          if rawget(env,key)==nil then env[key]='' end
        end
      elseif k=='IF' then
        local result=condition(substitute(node.value,env,node.value_start),p)
        execute(result and node.yes or (node.no or {}),env,depth+1)
      elseif k=='DO' then
        if node.closing~='' then fail(p,'Expected a bare %end') end
        local predicate_start,predicate=node.value:match('^%%[wW][hH][iI][lL][eE]%s*%(()(.*)%)$')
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
      else
        local definition=definitions[node.name]
        if not definition then fail(p,'Unknown macro %'..node.name) end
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
    elseif (node.kind=='string' or node.kind=='StringLiteral') and expanded:sub(first,first)=='"' and expanded:sub(last-1,last-1)=='"' then
      local parts,pos={},first+1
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
    if part.runtime_kind then pending[part.expanded_start]=part end
  end
  if not next(pending) then return end
  local seen={}
  local function visit(t)
    if type(t)~='table' or seen[t] then return end
    seen[t]=true
    local first=t.span and t.span.start_offset
    local part=pending[first]
    if part and (part.runtime_kind=='into' and t.kind=='IntoMacro' or
        part.runtime_kind=='reference' and t.tag=='VariableRef' and
        t.name.key=='__sas_runtime_macro_'..part.binding) then
      t.runtime_binding=part.binding
      pending[first]=nil
    end
    for _,child in pairs(t) do visit(child) end
  end
  visit(ast)
  for _,part in ipairs(map) do
    if pending[part.expanded_start] then
      diagnostics[#diagnostics+1]={code='MACRO-RUNTIME',severity='error',
        message='Runtime macro variables are supported only as standalone numeric DATA-step expressions',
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
