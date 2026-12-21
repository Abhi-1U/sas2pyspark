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


local runtime=require('sas2pyspark.dialects.spark_runtime')
local M={}
-- Public scalar kernels without a dedicated Column implementation. Use the
-- final helper name so native rewrites (e.g. literal-rate MORT) stay silent.
local scalar={}
for name in ([[
  airy beta byte catq char choosec collate compare compged complev dairy dequote
  digamma erf erfc fact first gamma htmldecode htmlencode intcindex intcycle
  intfit intfmt intget intindex intseas intshift inttest irr kbyte kcvt krank
  ksubstrb lbeta lgamma mort nliteral normal quote ranbin ranexp rank rannor
  ranpoi ranuni saving scanq soundex spedis subpad substrn trigamma trunc
  tzoneid tzonename tzoneoff tzones2u tzoneu2s tzonoff tzonue2s uniform
  urldecode urlencode inputc inputn putc putn constant scalar_findc substr_assign
]]):gmatch('%S+') do scalar[name]=true end

-- Only certify portable literal patterns here. The Python runtime checks the
-- full grammar, so uncertain forms must not enter a Spark higher-order lambda.
local function portable_regex(pattern,change)
  if type(pattern)~='string' then return false end
  local body,replacement
  if change then
    body,replacement=pattern:match('^s/([^/]+)/([^/]*)/[iso]*$')
    if not replacement or replacement:find('\\') or replacement:gsub('%$[1-9]',''):find('%$') or
        replacement:find('%$%d%d') then return false end
  else
    body=pattern:match('^m?/([^/]+)/[iso]*$')
  end
  if not body or body:find('(?',1,true) or body:find('&&',1,true) or
      body:find('\\[^dDsSwW./+*?^$(){}%[%]|\\%-]') then return false end
  for class in body:gmatch('%[([^%[%]]+)%]') do
    for first,last in class:gmatch('(.)%-(.)') do
      if first:byte()>last:byte() then return false end
    end
  end
  local tokens=body:gsub('\\.','x'):gsub('%[[^%[%]]+%]','x')
  if tokens:find('[%[%]{}]') or tokens:find('[%(%)]') and tokens:gsub('%b()',''):find('[%(%)]') then return false end
  if tokens:find('^[*+?]') or tokens:find('[*+?(|^$][*+?]') or tokens:find('()',1,true) then return false end
  if replacement and replacement:match('^%d') and select(2,tokens:gsub('%(',''))>=9 then return false end
  -- Empty matches use Python substitution semantics, including end-of-input.
  if change and tokens:find('[*?^$|]') then return false end
  return true
end

function M.requires_python(node,name)
  local id=node.function_id
  name=name or runtime.specs[id].kernel
  if id:match('^SAS_PRX') then return true end
  if scalar[name] or name:match('_handle$') or name:match('^prx.*_next') then return true end
  local function dynamic(i)
    return node.args[i] and (node.args[i].kind~='literal' or node.args[i].macro_parts~=nil)
  end
  local function flags(i)
    return tostring(node.args[i] and node.args[i].value or ''):lower():gsub(' ','')
  end
  if name=='intnx' or name=='intck' then
    -- Macro string options are driver parameters. Only Columns trigger dynamic intervals.
    for _,i in ipairs{1,4} do
      local arg=node.args[i]
      if arg and (arg.kind~='literal' or type(arg.value)~='string') then return true end
    end
    return false
  end
  if name=='rand' then return dynamic(1) or #node.args>1 or not ({uniform=true,unif=true,normal=true,norm=true})[flags(1)] end
  if name=='yrdif' or name=='count' or name=='indexw' then return dynamic(3) end
  if name=='findc' or name=='findw' then
    local word=name=='findw'
    if word and (dynamic(3) or node.args[3] and type(node.args[3].value)~='string' or #node.args>4) then return true end
    for i=word and 4 or 3,#node.args do
      local arg=node.args[i]
      if word or (arg.type or arg.value_type).kind=='character' then
        if dynamic(i) or type(arg.value)~='string' or
            flags(i):find(word and '[^adsluxcpwfnhgikotmr]' or '[^adsluxcpwfnhgikotbv]') then return true end
      end
    end
    return false
  end
  if name=='countc' then return dynamic(3) or flags(3):find('[^adsluxcpwfnhgikot]') end
  if name=='find' then return dynamic(3) or #node.args>3 or flags(3):find('[^it]') end
  if name=='scan' or name=='kscan' or name=='countw' or name=='compress' or name=='kcompress' then
    local i=(name=='scan' or name=='kscan') and 3 or 2
    local mods=flags(i+1)
    return dynamic(i) or dynamic(i+1) or mods:find('[qbrte]') or
      ((name:find('compress') or name=='kscan') and mods:find('i')) or
      (name:sub(1,1)~='k' and flags(i):find('[\128-\255]'))
  end
  if name=='holiday' then
    return dynamic(1) or flags(1)=='easter'
  end
  if name=='prxmatch' or name=='prxchange' or name=='prxparse_compiled' then
    local pattern=node.args[1].value
    if dynamic(1) or type(pattern)~='string' then return true end
    if name=='prxchange' then
      local count=node.args[2]
      local times=require('sas2pyspark.functions.numeric').constant_numeric(count)
      if count.macro_parts or (count.operand and count.operand.macro_parts) or
          (times~=-1 and times~=0 and times~=1) then return true end
    end
    return not portable_regex(pattern,name=='prxchange' or (name=='prxparse_compiled' and pattern:sub(1,2)=='s/'))
  end
end

-- Only opt in functions with an idiomatic Column builder. SQL and strict
-- plans still need their own native implementations for loop expressions.
local foldable={}
for id in ([[
  PROPCASE KPROPCASE TRANSLATE KTRANSLATE REPEAT VERIFY INDEXC INDEXW
  FINDC FINDW COUNT COUNTC WEEK YYQ NWKDOM JULDATE JULDATE7 DATEJUL
  DATDIF YRDIF HOLIDAY PRXMATCH PRXCHANGE CAT CATS CATT CATX
  LEFT RIGHT REVERSE FIND KLEFT KRIGHT KLENGTH KLENGTHB KINDEX KINDEXC KVERIFY
  KUPCASE KLOWCASE KTRIM KTRIMN KSTRIP KTRANWRD KSUBSTR KSCAN KCOMPRESS
  DIVIDE FUZZ COMPFUZZ COMPOUND NPV
]]):gmatch('%S+') do foldable[id]=true end

function M.column_fold(node)
  local id=node.function_id
  if id:match('^ANY') or id:match('^NOT') then return true end
  if id=='KCOUNTW' then return not M.requires_python(node,'countw') end
  if id=='CONSTANT' then
    for _,arg in ipairs(node.args) do
      if arg.kind~='literal' or arg.macro_parts then return false end
    end
    return true
  end
  if id=='MORT' or id=='SAVING' then
    return node.args[3].kind=='literal' and not node.args[3].macro_parts
  end
  return foldable[id] and not M.requires_python(node)
end

return M
