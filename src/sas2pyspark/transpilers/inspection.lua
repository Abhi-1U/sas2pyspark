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

-- Spark SQL for descriptor reports and distributed row comparisons.
local M={}
local function table_name(d,name)
  local parts={}
  for part in name:gmatch('[^.]+') do parts[#parts+1]=d.quote_identifier(part) end
  return table.concat(parts,'.')
end

local function contents(d,p)
  local function text(value) return d.render_literal(value or '',{kind='character'}) end
  local function format(value)
    value=(value or ''):upper()
    local name,width,dec=value:match('^(.-)(%d*)%.(%d*)$')
    return text(name or value),tonumber(width) or 0,tonumber(dec) or 0
  end
  local rows={}
  for i,c in ipairs(p.descriptor) do
    local attrs=c.attributes or {}
    local fmt,w,dec=format(attrs.format)
    local inf,iw,idec=format(attrs.informat)
    rows[i]='('..table.concat({text(p.library),text(p.member),"'DATA'",text(c.name),
      c.type.kind=='numeric' and 1 or 2,attrs.length or c.type.length or 8,i,text(attrs.label),
      fmt,w,dec,inf,iw,idec},', ')..')'
  end
  local cols='LIBNAME, MEMNAME, MEMTYPE, NAME, TYPE, LENGTH, VARNUM, LABEL, FORMAT, FORMATL, FORMATD, INFORMAT, INFORML, INFORMD'
  local fields=p.short and 'NAME' or cols..', NOBS, '..#rows..' AS NVAR'
  return 'SELECT '..fields..' FROM VALUES\n'..table.concat(rows,',\n')..' AS descriptor('..cols..')'..
    '\nCROSS JOIN (SELECT COUNT(*) AS NOBS FROM '..table_name(d,p.source)..') AS observations'..
    '\nORDER BY '..(p.varnum and 'VARNUM' or 'UPPER(NAME)')
end

-- Synthetic column aliases avoid collisions with application names on either side.
local function side(d,p,left)
  local name=left and p.source or p.compare
  local tag=left and 'left' or 'right'
  local function read(c)
    local field=d.quote_identifier(c.source_name or c.name)
    if c.type.kind=='character' then return "RTRIM(COALESCE("..field..", ''))" end
    return field
  end
  local items,groups,keys,order,by_order={},{},{},{},{}
  for i,key in ipairs(p.keys) do
    local expr=read(key[tag])
    items[#items+1]=expr..' AS k'..i
    keys[i]=expr
    if i<=p.by_count then
      groups[i]=expr
      by_order[i]=expr..(key.descending and ' DESC' or ' ASC')
    else order[#order+1]=expr end
  end
  if p.left_order then
    for i,key in ipairs(left and p.left_order or p.right_order) do
      local value=read(key.column)
      keys[#keys+1]=value
      order[i]=value..(key.descending and ' DESC' or ' ASC')
    end
  end
  for i,pair in ipairs(p.values) do items[#items+1]=read(pair[tag])..' AS v'..i end
  local partition=#groups>0 and 'PARTITION BY '..table.concat(groups,', ')..' ' or ''
  items[#items+1]='ROW_NUMBER() OVER ('..partition..'ORDER BY '..table.concat(order,', ')..') AS pos'
  -- BASE and COMPARE count the entire input. Only paired differences
  -- restart numbering at each BY boundary.
  if #groups>0 and (p.base or p.comp) then
    items[#items+1]='ROW_NUMBER() OVER (ORDER BY '..table.concat(by_order,', ')..', '..
      table.concat(order,', ')..') AS original_pos'
  end
  items[#items+1]='COUNT(*) OVER (PARTITION BY '..table.concat(keys,', ')..') AS copies'
  return '(SELECT '..table.concat(items,', ')..' FROM '..table_name(d,name)..')'
end

local function equal(p,x,y,pair)
  local exact='('..x..' <=> '..y..')'
  if pair.width or p.method=='EXACT' then return exact end
  local bound=tostring(p.criterion)
  local diff='ABS('..y..' - '..x..')'
  if p.method=='RELATIVE' then bound=bound..' * (ABS('..x..') / 2D + ABS('..y..') / 2D)'
  elseif p.method=='PERCENT' then diff='('..diff..' / NULLIF(ABS('..x..'), 0D)) * 100D' end
  return '('..exact..' OR COALESCE('..diff..' <= '..bound..', FALSE))'
end

local function difference(p,x,y,pair)
  if pair.width then
    local size=tostring(pair.width)
    local function letter(v) return "SUBSTRING(RPAD("..v..", "..size..", ' '), j, 1)" end
    local mask="CONCAT_WS('', TRANSFORM(SEQUENCE(1, "..size.."), j -> IF("..
      letter(x)..' = '..letter(y)..", '.', 'X')))"
    return mask,mask
  end
  local dif='('..y..' - '..x..')'
  local percent='('..dif..' / NULLIF('..x..', 0D)) * 100D'
  if p.unequal then
    local same=equal(p,x,y,pair)
    dif='IF('..same..', NULL, '..dif..')'
    percent='IF('..same..', NULL, '..percent..')'
  end
  return dif,percent
end

local function compare(d,p)
  local join,selects,keys,by,order,tests={},{},{},{},{},{}
  for i,key in ipairs(p.keys) do
    join[i]='a.k'..i..' <=> b.k'..i
    local name='k'..i
    selects[#selects+1]='COALESCE(a.'..name..', b.'..name..') AS '..name
    if i<=p.by_count then by[i]=name else order[#order+1]=name end
    keys[i]=name..' AS '..d.quote_identifier(key.name)
  end
  if p.left_order then
    join[#join+1]='a.pos = b.pos'
    order[1]='COALESCE(apos, bpos)'
  end
  for i,col in ipairs(p.values) do
    local x,y='a.v'..i,'b.v'..i
    selects[#selects+1]=x..' AS x'..i
    selects[#selects+1]=y..' AS y'..i
    tests[i]=equal(p,x,y,col)
  end
  selects[#selects+1]='a.pos AS apos'
  selects[#selects+1]='b.pos AS bpos'
  local aobs,bobs='apos','bpos'
  if p.by_count>0 and (p.base or p.comp) then
    selects[#selects+1]='a.original_pos AS aobs'
    selects[#selects+1]='b.original_pos AS bobs'
    aobs,bobs='aobs','bobs'
  end
  selects[#selects+1]=(#tests==0 and 'TRUE' or '('..table.concat(tests,' AND ')..')')..' AS same_values'
  local pairs='SELECT '..table.concat(selects,', ')..'\nFROM '..side(d,p,true)..' AS a\nFULL OUTER JOIN '..
    side(d,p,false)..' AS b ON '..table.concat(join,' AND ')..
    "\nWHERE IF(a.copies > 1 OR b.copies > 1, RAISE_ERROR('PROC COMPARE requires unique ID or sequence within BY group'), TRUE)"
  local partition=#by>0 and 'PARTITION BY '..table.concat(by,', ')..' ' or ''
  local ranked='SELECT *, SUM(IF(apos IS NOT NULL AND bpos IS NOT NULL, 1, 0)) OVER ('..partition..
    'ORDER BY '..table.concat(order,', ')..' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS matched FROM (\n'..
    pairs..'\n) AS paired'
  local kinds={}
  if p.base then kinds[#kinds+1]="IF(apos IS NOT NULL, 'BASE', NULL)" end
  if p.comp then kinds[#kinds+1]="IF(bpos IS NOT NULL, 'COMPARE', NULL)" end
  for _,kind in ipairs{'DIF','PERCENT'} do
    if p[kind:lower()] then kinds[#kinds+1]="IF(apos IS NOT NULL AND bpos IS NOT NULL, '"..kind.."', NULL)" end
  end
  local result=keys
  result[#result+1]='row_kind AS _TYPE_'
  result[#result+1]="CASE row_kind WHEN 'BASE' THEN "..aobs.." WHEN 'COMPARE' THEN "..bobs.." ELSE matched END AS _OBS_"
  for i,col in ipairs(p.values) do
    local x,y='x'..i,'y'..i
    local dif,percent=difference(p,x,y,col)
    result[#result+1]="CASE row_kind WHEN 'BASE' THEN "..x.." WHEN 'COMPARE' THEN "..y..
      (p.dif and " WHEN 'DIF' THEN "..dif or '')..(p.percent and " WHEN 'PERCENT' THEN "..percent or '')..
      ' END AS '..d.quote_identifier(col.name)
  end
  return 'SELECT '..table.concat(result,', ')..'\nFROM (\n'..ranked..'\n) AS compared\n'..
    'LATERAL VIEW EXPLODE(ARRAY('..table.concat(kinds,', ')..')) kinds AS row_kind\nWHERE row_kind IS NOT NULL'..
    (p.unequal and ' AND (apos IS NULL OR bpos IS NULL OR NOT same_values)' or '')
end

function M.query(d,p)
  local sql=p.kind=='contents' and contents(d,p) or compare(d,p)
  if not p.projection then return sql end
  local fields={}
  for i,c in ipairs(p.projection) do
    fields[i]=d.quote_identifier(c.source_name)..' AS '..d.quote_identifier(c.name)
  end
  return 'SELECT '..table.concat(fields,', ')..'\nFROM (\n'..sql..'\n) AS inspection'
end
return M
