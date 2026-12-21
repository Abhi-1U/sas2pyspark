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
local function compile(source,native)
  local key={{name='id',type='numeric'},{name='x',type='numeric'},
    {name='s',type='character',length=12}}
  local r=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,
    spark_native_inputs=native,spark_write_order='preserve',
    schema_provider={src=key,ref=key,short={{name='s',type='character',length=1}}}})
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  assert.is_nil(r.sql.python:find('spark.sql(',1,true),r.sql.python)
  return r.sql.python,r.sql.output_manifest.tables,r.sql.statements
end

describe('Migration review SQL regressions',function()
  it('resolves the widest character descriptor across UNION arms without changing its source',function()
    for _,native in ipairs{true,false} do
      local code,tables=compile([[
        proc sql;
          create table combined as select s from short union select s from src;
          create table stacked as select s from short union all select s from src;
          create table unchanged as select s from short;
          select s from short union select s from src order by s;
        quit;
      ]],native)
      assert.equals(12,tables[1].columns[1].sas.length)
      assert.equals(12,tables[2].columns[1].sas.length)
      assert.equals(1,tables[3].columns[1].sas.length)
      local _,pads=code:gsub('SAS%.char_pad%(F%.col%("s"%), 12%)','')
      assert.equals(2,pads,code)
    end
  end)

  it('keeps same-name GROUP BY columns distinct through HAVING and projection',function()
    local code=compile([[
      proc sql;create table result as
        select a.id as first_id,b.id,sum(a.x) as __sas_group_2
        from src a full join ref b on a.id=b.id
        group by a.id,b.id having b.id>0 order by b.id;
      quit;
    ]],true)
    assert.matches('F.col("ref.id").alias("__sas_group_2_")',code,1,true)
    assert.matches('F.col("__sas_group_2_") > F.lit(0.0)',code,1,true)
    assert.matches('(F.col("__sas_group_2_")).alias("id")',code,1,true)
  end)

  it('converts grouped NMISS counts to the declared Spark numeric type',function()
    local code,tables=compile([[
      proc sql;create table totals as
        select id,nmiss(x) as n,nmiss(distinct s) as nc from src group by id;
      quit;
    ]],true)
    for i,name in ipairs{'n','nc'} do
      assert.equals('DOUBLE',tables[1].columns[i+1].spark_type)
      assert.matches('.cast("double").alias("'..name..'")',code,1,true)
    end
  end)

  it('retains FREQ missing counts and excludes them only from default percentages',function()
    local code,_,sql=compile('proc freq data=src; tables s / out=stats;run;',true)
    assert.is_nil(code:find('rows.filter(',1,true))
    assert.matches('F.sum(eligible_count)',code,1,true)
    assert.is_nil(sql[1].sql:find('WHERE',1,true))
    assert.matches('IS NOT NULL THEN f END',sql[1].sql,1,true)
    local inclusive=compile('proc freq data=src; tables s / out=stats missing;run;',true)
    assert.is_nil(inclusive:find('eligible_count',1,true))
  end)
end)
