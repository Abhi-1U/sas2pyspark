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

local compiler=require('sas2pyspark')
local columns={{name='seq',type='numeric'},{name='grp',type='numeric'},{name='amount',type='numeric'}}
local order={key='seq',stable=true,unique=true,source='metadata',sorted_by={'grp'}}
local function compile(body,mode,metadata)
  local r=compiler.transpile('data want; '..body..' run;',{
    dialect='pyspark',standalone=true,spark_fidelity=mode or 'idiomatic',
    spark_native_inputs=mode~='strict',spark_lazy_work=mode~='strict',
    fail_on_incomplete=true,spark_profile='minio-delta',
    schema_provider={detail=columns,more=columns},observation_order=metadata or {detail=order,more=order}
  })
  if r.ok then
    assert.is_nil(r.sql.python:find('sas_runtime',1,true))
    assert.is_nil(r.sql.python:find('addPyFile',1,true))
  end
  return r
end
local function accepted(body,mode,metadata)
  local r=compile(body,mode,metadata)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql.python,r.sql.output_manifest.tables[1].columns
end

describe('P2 sequential DATA step',function()
  for _,mode in ipairs{'strict','idiomatic'} do
    it('evaluates dependent updates as one ordered recurrence in '..mode,function()
      local py,cols=accepted([[
        set detail;
        by grp;
        length marker $3;
        retain balance prior (10 .) age 0 marker 'UNK';
        prior=balance;
        if first.grp then do; balance=0; age=0; end;
        if amount>0 then balance=balance+amount;
        else if amount ne . then balance=balance*2+amount;
        if balance>prior then marker='NEW';
        age=age+1;
        if last.grp then output;
      ]],mode)
      assert.matches('SAS-RETAIN-FOLD',py,1,true)
      assert.matches('AGGREGATE(COLLECT_LIST(',py,1,true)
      assert.equals(7,#cols)
    end)
    it('supports variable ranges, scalar defaults and grouped repeated initializers in '..mode,function()
      local py,cols=accepted('set detail; retain x1-x3 (2*1 -4) y z 7 neg -3; x1=x1*x2;',mode)
      assert.equals(9,#cols)
      assert.matches('SAS-RETAIN-FOLD',py,1,true)
      local simple=accepted('set detail; retain x 0; x=x+amount;',mode)
      assert.is_nil(simple:find('SAS-RETAIN-FOLD',1,true))
    end)
    it('supports IF queues, conditional STOP and concatenated SET controls in '..mode,function()
      local py,cols=accepted([[
        set detail(in=a where=(amt>0) rename=(amount=amt)) more(in=b rename=(amount=amt)) end=e;
        if lag(amt)>0 then rise=1;
        if b then do; if dif(amt)<0 then decline=1; end;
        if seq=4 then stop;
        source=a;
        done=e;
      ]],mode)
      assert.equals(7,#cols)
      assert.matches('lag(',py:lower(),1,true)
      local _,keys=accepted([[
        set detail more;
        by grp;
        index=_n_;
        opening=first.grp;
        closing=last.grp;
      ]],mode)
      assert.equals(6,#keys)
    end)
    it('allows simple source tagging without order metadata in '..mode,function()
      local _,cols=accepted('set detail(in=d) more(in=m); from_detail=d; from_more=m;',mode,{})
      assert.equals(5,#cols)
      assert.equals('from_detail',cols[4].name)
    end)
  end
  it('rejects invalid RETAIN lists and unsafe dependencies',function()
    for _,item in ipairs{
      {'retain x y (1 2 3);','SEM-RETAIN'},
      {'retain x y (0*1);','SEM-RETAIN'},
      {'retain x z (1 bad);','SEM-RETAIN'},
      {'retain x; retain x;','SEM-RETAIN'},
      {'retain x 2; x=gamma(x);','SPARK-RETAIN-UDF'},
      {'retain x 0; prev=x; if grp; x=x+amount;','SEM-RETAIN-UPDATE'},
      {'retain x 0; do i=1 to 2; x=x+amount; end;','SEM-RETAIN-UPDATE'},
    } do
      local r=compile('set detail; '..item[1])
      assert.is_false(r.ok,item[1])
      assert.equals(item[2],r.diagnostics[#r.diagnostics].code,item[1])
    end
  end)
  it('requires verified order before carrying state or stopping a step',function()
    for _,item in ipairs{
      {'set detail; retain x 1; x=x*amount;','SEM-ORDER-REQUIRED'},
      {'set detail; if seq>3 then stop;','SEM-ORDER-REQUIRED'},
      {'set detail more; total+amount;','SEM-ORDER-REQUIRED'},
      {'set detail more; by grp; if last.grp;','SEM-BY-SORT'},
      {'set detail(in=a) more(in=a);','SEM-SET-IN'},
      {'set detail(in=grp);','SEM-SET-IN'},
      {'set detail(in=a); a=0;','SEM-SET-IN'},
      {'set detail; output; if seq>3 then stop;','SEM-STOP'},
    } do
      local r=compile(item[1],'strict',{})
      assert.is_false(r.ok,item[1])
      assert.equals(item[2],r.diagnostics[#r.diagnostics].code,item[1])
    end
  end)
end)
