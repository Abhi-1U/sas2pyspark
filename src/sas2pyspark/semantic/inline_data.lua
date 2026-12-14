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

--- Interpret one SAS list INPUT record per physical DATALINES line.
local literals=require('sas2pyspark.lexer.literals')
local M={}

local function trim(value)
  return value:match('^%s*(.-)%s*$')
end

function M.informat(raw,character)
  if not raw then return {kind=character and 'character' or 'numeric'} end
  local prefix,width,decimals=raw:upper():match('^([%a$]*)(%d+)%.(%d*)$')
  width,decimals=tonumber(width),tonumber(decimals) or 0
  if not width or width<1 or width>32767 or decimals>width then return nil end
  if prefix=='$' or prefix=='$CHAR' then
    if decimals==0 then return {kind='character',width=width,raw=prefix=='$CHAR'} end
  elseif not character then
    if (prefix=='DATE' or prefix=='YYMMDD' or prefix=='MMDDYY' or
        prefix=='DDMMYY' or prefix=='E8601DA') and decimals==0 then
      return {kind='numeric',semantic_kind='date',format=prefix,width=width}
    end
    if prefix=='' or prefix=='BEST' or prefix=='COMMA' then
      return {kind='numeric',format=prefix,width=width,decimals=decimals}
    end
  end
end

local function delimited(line,delimiter,dsd)
  local fields,p,n={},1,#line
  repeat
    local stop=line:find(delimiter,p,true) or n+1
    if dsd then
      local start=p
      -- Spaces around a quoted field are outside its payload.
      if delimiter~=' ' and delimiter~='\t' then
        start=line:match('^[ \t]*()',p)
      end
      local quote=line:sub(start,start)
      if quote=='"' or quote=="'" then
        local chunks={}
        local pos=start+1
        while true do
          local found=line:find(quote,pos,true)
          if not found then return nil,'Unterminated quoted field' end
          chunks[#chunks+1]=line:sub(pos,found-1)
          pos=found+1
          if line:sub(pos,pos)~=quote then break end
          chunks[#chunks+1]=quote
          pos=pos+1
        end
        stop=line:find(delimiter,pos,true) or n+1
        if line:sub(pos,stop-1):find('%S') then
          return nil,'Unexpected characters after a quoted field'
        end
        fields[#fields+1]=table.concat(chunks)
      else
        fields[#fields+1]=line:sub(p,stop-1)
      end
    elseif stop>p then
      fields[#fields+1]=line:sub(p,stop-1)
    end
    p=stop+1
  until stop>n
  return fields
end

local function parse_date(text,format,cutoff)
  if format=='DATE' then
    local value=text:gsub('[ /%-]','')
    if not value:match('^%d%d?%a%a%a%d+$') then return nil end
    local literal,issues=literals.scan("'"..value.."'d",1,cutoff)
    return literal and #issues==0 and literal.value or nil
  end
  local a,b,c=text:match('^(%d+)[/%-%.](%d+)[/%-%.](%d+)$')
  if not a then
    if format=='YYMMDD' then a,b,c=text:match('^(%d%d%d?%d?)(%d%d)(%d%d)$')
    elseif format~='E8601DA' then a,b,c=text:match('^(%d%d)(%d%d)(%d%d%d?%d?)$') end
  end
  if format=='E8601DA' and not text:match('^%d%d%d%d%-%d%d%-%d%d$') then return nil end
  if not a then return nil end
  local year,month,day
  if format=='YYMMDD' or format=='E8601DA' then year,month,day=a,b,c
  elseif format=='MMDDYY' then year,month,day=c,a,b
  else year,month,day=c,b,a end
  if (#year~=2 and #year~=4) or #month>2 or #day>2 then return nil end
  year,month,day=tonumber(year),tonumber(month),tonumber(day)
  if year<100 and #(format=='YYMMDD' and a or c)==2 then
    cutoff=cutoff or literals.YEARCUTOFF
    year=cutoff+(year-cutoff)%100
  end
  return literals.sas_date_to_days(year,month,day)
end

local function value_for(token,format,typ,cutoff)
  local text=format.raw and token or trim(token)
  if format.width then text=text:sub(1,format.width) end
  if typ.kind=='character' then
    if text:find('[%z\128-\255]') then return nil,'Inline character fields require ASCII' end
    if text=='.' and not format.raw then text='' end
    text=text:sub(1,typ.length)
    return {value=text..string.rep(' ',typ.length-#text)}
  end
  if text=='' or text=='.' then return {} end
  if format.semantic_kind then
    local date=parse_date(text,format.format,cutoff)
    return date and {value=date},'Invalid date field'
  end
  if format.format=='COMMA' then text=text:gsub('[,%$ ]','') end
  if not text:match('^[+%-]?[%d.]') or text:find('[^%d.eE+%-]') then
    return nil,'Invalid numeric field'
  end
  local value=tonumber(text)
  if not value or math.abs(value)==math.huge then return nil,'Invalid numeric field' end
  if format.decimals and format.decimals>0 and not text:find('[.eE]') then
    value=value/10^format.decimals
  end
  return {value=value}
end

function M.rows(raw,columns,formats,opts,on_error,cutoff)
  local result={}
  local delimiter=opts.delimiter or (opts.dsd and ',' or nil)
  local first_line=raw.span.start_line
  for line in (raw.raw..'\n'):gmatch('([^\n]*)\n') do
    line=line:gsub('\r$','')
    if line:find('%S') then
      local fields,issue
      if delimiter then fields,issue=delimited(line,delimiter,opts.dsd)
      else
        fields={}
        for token in line:gmatch('%S+') do fields[#fields+1]=token end
      end
      if not fields then on_error(first_line,issue) end
      if #fields>#formats or #fields<#formats and not opts.short_records then
        on_error(first_line,'Expected one field per INPUT variable')
      end
      local row={}
      for i,format in ipairs(formats) do
        local cell,message=value_for(fields[i] or '',format,columns[i].type,cutoff)
        if not cell then on_error(first_line,message..' for '..columns[i].name) end
        row[i]=cell
      end
      row[#columns]={value=#result+1}
      result[#result+1]=row
    end
    first_line=first_line+1
  end
  return result
end

return M
