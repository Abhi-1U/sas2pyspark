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

-- Run from the repository root with lua tests/integration/if_functions.lua.
-- Exercise five branch patterns, four loop patterns and loop-carried inputs.
-- This checks
-- compilation only. spark_if_functions.py checks values on both branch paths.
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local compiler=require('sas2pyspark')
local cases={}
for name,spec in pairs(require('sas2pyspark.dialects.spark_runtime').specs) do
 if not name:match('^SAS_') then
   local args={}
   for i=1,spec.min do args[i]=spec.shape:sub(i,i)=='c' and 's' or 'x' end
   cases[name]=table.concat(args,',')
 end
end
local function add(names,args)
 for n in names:gmatch('%S+') do cases[n]=args end
end
add('ABS INT ROUND SIGN LOG LOG10 LOG2 LOG1PX SQRT EXP MISSING VNAME VLABEL','x')
add('DAY YEAR WEEKDAY MONTH DATEPART HOUR MINUTE SECOND TIMEPART','x')
add('DATE TIME DATETIME TODAY','')
add('SUM MEAN MAX MIN RANGE MEDIAN CMISS STD VAR CV CSS IQR USS GEOMEAN HARMEAN COALESCE N NMISS','x,y')
add('ORDINAL CHOOSEN LARGEST SMALLEST WHICHN','1,x,y')
add('COALESCEC WHICHC',"s,'z'")
add('PCTL','50,x,y')
add('MD5 SHA1 SHA224 SHA256 SHA384 SHA512','s')
add('INPUT',"s,8.")
add('PUT',"x,z4.")
add('INPUTN',"s,'8.'")
add('INPUTC PUTC',"s,'$8.'")
add('PUTN',"x,'z4.'")
add('PRXMATCH',"'/ab/',s")
add('PRXCHANGE',"'s/a/b/',1,s")
add('PRXPARSE',"'/a/'")
add('INDEX KINDEX INDEXC KINDEXC COUNT COUNTC FIND FINDC FINDW INDEXW',"s,'a'")
add('SUBSTR SUBSTRN KSUBSTR KSUBSTRB SUBPAD CHAR SCAN SCANQ KSCAN','s,1')
add('RANBIN','13,8,.5')
add('RAND',"'uniform'")
add('DATDIF YRDIF',"x,y,'ACT/ACT'")
add('CONSTANT',"'PI'")
add('INTCK',"'month',x,y")
add('INTNX',"'month',x,1,'end'")
add('INTSEAS INTTEST INTSHIFT INTCYCLE INTFMT',"'month'")
add('INTFIT',"x,y,'D'")
add('INTINDEX INTCINDEX',"'month',x")
add('NWKDOM','1,1,1,2024')
add('DATEJUL','2024060')
add('YYQ','2024,1')
add('MDY','1,x,2024')
add('DHMS','x,1,2,3')
add('HMS','1,2,x')
add('HOLIDAY',"'CHRISTMAS',2024")
add('KCVT',"s,'utf-8','utf-8'")
add('IFC',"x,s,'a'")
add('CHOOSEC',"1,s,'a'")
add('COMPOUND SAVING','100,.,.1,2')
add('MORT','100,.,0,10')
add('IRR','2,-100,110')
add('NPV','21,2,-100,110')
add('CATQ',"'1',s")
add('TRUNC','x,4')
add('TRANSLATE KTRANSLATE',"s,'b','a'")
add('DIM LBOUND HBOUND','nums')
add('LAG LAG2 DIF DIF2','x')
local order={}
for n in pairs(cases) do order[#order+1]=n end
table.sort(order)

local function compile(body,mode)
  return compiler.transpile('data want;set src;array nums[2] x y;'..body..'run;',{
    dialect='pyspark',spark_fidelity=mode,spark_lazy_work=mode=='idiomatic',
    schema_provider={src={{name='flag',type='numeric'},{name='x',type='numeric'},
      {name='y',type='numeric'},{name='s',type='character',length=12}}},
    observation_order={key='y',stable=true,unique=true,source='metadata'}})
end

local queues={LAG=true,LAG2=true,DIF=true,DIF2=true}
-- These calls are stateful or depend on the execution environment.
local scalar_only={}
for name in ([[
  NORMAL RANBIN RANEXP RANNOR RANPOI RANUNI UNIFORM
  TZONEID TZONENAME TZONEOFF TZONES2U TZONEU2S TZONOFF TZONUE2S
]]):gmatch('%S+') do scalar_only[name]=true end
local nonrepeatable={DATE=true,DATETIME=true,TIME=true,TODAY=true,RAND=true,UUIDGEN=true}

local function check_loops(mode,name,assign,other,test)
  local passed=0
  for i,body in ipairs{
    'do i=1 to 2; if i=1 then '..assign..' else z='..other..'; end;',
    'if flag then do i=2 to 1 by -1; if '..test..' then v=i;else v=0;output;end;',
    'do i=1 to 2; if flag then do j=1 to i; if j>1 then do;'..assign..
      'end;else if x then z='..other..';output;end;end;',
    'if flag then do; do i=1 to 2;'..assign..'output;end;end; else output;',
  } do
    local result=compile(body,mode)
    local expected=queues[name] and 'SEM-LAG-CONTEXT'
      or i==4 and (scalar_only[name] or nonrepeatable[name]) and 'SQL-OUTPUT-REPLAY'
      or scalar_only[name] and 'SPARK-DO-UDF'
    local diagnostic=result.diagnostics[#result.diagnostics] or {}
    if expected then
      assert(not result.ok and diagnostic.code==expected,mode..' '..body..' expected '..expected)
    else
      assert(result.ok,mode..' '..body..' '..(diagnostic.message or ''))
      passed=passed+1
    end
  end
  return passed
end
for _,mode in ipairs{'idiomatic','strict'} do
  local supported,restricted,loops=0,0,0
  local changing,blocked=0,0
  for _,name in ipairs(order) do
    local expr=name..'('..cases[name]..')'
    local assign='z='..expr..';'
    local base=compile(assign,mode)
    assert(base.ok,mode..' '..expr..' failed standalone compilation')
    local col=base.sql.output_manifest.tables[1].columns[5]
    local numeric=col.sas.type=='numeric'
    local other=numeric and '0' or col.spark_type=='BINARY' and expr or "' '"
    local test=numeric and expr..'>0' or expr.." ne ' '"
    for _,body in ipairs{
      'if flag then '..assign,
      'if flag then '..assign..' else z='..other..';',
      'if flag then z='..other..';else '..assign,
      'if flag then do;'..assign..'end;else do;z='..other..';end;',
      'if '..test..' then z=1;else z=0;',
    } do
      local result=compile(body,mode)
      local diagnostic=result.diagnostics[1] or {}
      if queues[name] then
        assert(not result.ok and diagnostic.code=='SEM-LAG-CONTEXT',mode..' '..body)
      else
        assert(result.ok,mode..' '..body..' '..(diagnostic.message or ''))
      end
    end
    loops=loops+check_loops(mode,name,assign,other,test)
    -- Use the same calls with newly assigned arguments. A scalar Python
    -- call must never be moved above the loop when its input changes.
    if expr:match('%f[%w]x%f[%W]') or expr:match('%f[%w]s%f[%W]') then
      local body='do i=1 to 2; x=x+1;s=put(i,z2.); if flag then '..assign..'output;end;'
      local r=compile(body,mode)
      if r.ok then
        assert(not queues[name],mode..' '..body)
        changing=changing+1
      else
        local diagnostic=r.diagnostics[#r.diagnostics] or {}
        local expected=queues[name] and 'SEM-LAG-CONTEXT' or 'SPARK-DO-UDF'
        assert(diagnostic.code==expected,mode..' '..body..' '..(diagnostic.message or ''))
        blocked=blocked+1
      end
    end
    if queues[name] then restricted=restricted+1 else supported=supported+1 end
  end
  assert(changing>=(mode=='idiomatic' and 178 or 110),mode..' lost loop-carried function coverage')
  print(mode,changing..' changing-input calls compiled',blocked..' restricted')
  print(mode,loops..' loop combinations compiled',(#order*4-loops)..' expected restrictions')
  print(mode,supported..' conditional calls supported',restricted..' queue calls rejected as expected')
end
