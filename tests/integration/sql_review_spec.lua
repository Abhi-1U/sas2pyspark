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
  it('joins correlated WHERE summaries on their keys without leaking helper columns',function()
    local code,tables,sql=compile([[
      proc sql;
        create table above as select t.* from src t where t.x >
          (select avg(i.x) from src i where i.id=t.id and i.x>0);
        create table absent as select * from src t where
          (select count(*) from ref i where t.id=i.id and t.s=i.s)=0;
      quit;
    ]],true)
    assert.equals(3,#tables[1].columns)
    assert.equals(3,#tables[2].columns)
    assert.matches('df_src.alias("t")',code,1,true)
    assert.matches('.groupBy(F.col("i.id"))',code,1,true)
    assert.matches('F.avg(F.col("i.x"))',code,1,true)
    assert.matches('F.col("t.id").eqNullSafe(',code,1,true)
    assert.matches('SAS.text_eq(F.col("t.s")',code,1,true)
    assert.matches('.isNull(), F.lit(0.0)',code,1,true)
    assert.matches('LEFT JOIN',sql[1].sql,1,true)
    assert.matches('GROUP BY `i`.`id`',sql[1].sql,1,true)
    assert.matches('`t`.`id` <=>',sql[1].sql,1,true)
    assert.is_nil(sql[2].sql:find('SELECT%s+%*'))
  end)

  it('respects local alias shadowing and rejects unsupported outer references',function()
    local code=compile([[
      proc sql; create table result as select id from src t where x >
        (select avg(x) from ref t where t.id=t.id); quit;
    ]],true)
    assert.matches('.crossJoin(',code,1,true)
    local key={{name='id',type='numeric'},{name='x',type='numeric'}}
    for _,subquery in ipairs{
      'select avg(t.x) from src i where i.id=t.id',
      'select avg(i.x) from src i where i.id>t.id',
      'select avg(i.x) from src i where i.id=t.id or i.x>0',
      'select avg(i.x) from src i where i.id=t.id group by i.id',
      'select i.x from src i where i.id=t.id',
    } do
      local source='proc sql; select t.id from src t where t.x > ('..subquery..'); quit;'
      local result=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,schema_provider={src=key}})
      assert.is_false(result.ok,subquery)
      assert.is_nil(result.sql)
    end
  end)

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

  it('projects numeric SQL flags that can be compared or summarized in following steps',function()
    local code,tables=compile([[
      proc sql;
        create table flags as select id,x>0 as pos from src;
        create table totals as select sum(pos) as n from flags;
        create table direct as select sum(x>0) as n from src;
      quit;
      data positive; set flags; if pos=1; run;
    ]],true)
    assert.equals('DOUBLE',tables[1].columns[2].spark_type)
    assert.matches('.cast("double").alias("pos")',code,1,true)
    assert.matches('F.sum(F.col("pos"))',code,1,true)
    assert.matches('F%.sum%(%(F%.coalesce.-%.cast%("double"%)%)',code)
  end)

  it('applies scalar expressions to normalized character keys after grouping',function()
    local code=compile([[
      proc sql;create table totals as
        select upcase(s) as s, sum(x) as n from src group by s;
      quit;
    ]],true)
    assert.matches('%.groupBy%(F%.rtrim.-%.agg%(.-%.select%(.-SAS%.upcase',code)
  end)

  it('uses named summaries before HAVING, derived metrics and ordering',function()
    local code=compile([[
      proc sql;create table audit as
        select a.s,count(distinct b.id) as n,sum(b.x) as net,
          sum(case when b.x<0 then 1 else 0 end) as debits,
          calculated net/calculated n as avg_per_id
        from src a left join ref b on a.id=b.id
        group by a.s having calculated n>0 order by net desc;
      quit;
    ]],true)
    assert.is_nil(code:find('__sas_summary',1,true),code)
    assert.is_nil(code:find('.select(',1,true),code)
    assert.matches('%.groupBy%(.-%.agg%(.-%.alias%("n"%).-%.alias%("net"%).-%.alias%("debits"%)',code)
    assert.matches('%.filter%(.-F%.col%("n"%).-%.withColumn%(%s*"avg_per_id".-%.orderBy%(',code)
    assert.matches('F.try_divide(F.col("net"), F.col("n"))',code,1,true)
    assert.matches('F.col("net").desc_nulls_last()',code,1,true)
  end)

  it('keeps renamed keys, shadowing aggregates and hidden sort values distinct',function()
    local code=compile([[
      proc sql;create table audit as
        select id as account,sum(x) as id,calculated id as copy
        from src group by src.id order by count(*) desc;
      quit;
    ]],true)
    assert.matches('%.alias%("__sas_agg_2"%).-%.select%(.-%.alias%("account"%).-%.alias%("id"%)',code)
    assert.matches('F%.col%("id"%).-%.alias%("copy"%)',code)
    assert.matches('%.orderBy%(F%.col%("__sas_order_1"%).-%.drop%("__sas_order_1"%)',code)
  end)

  it('batches independent grouped calculations but shares a referenced draw only once',function()
    local code=compile([[
      proc sql;create table grouped as
        select id,sum(x) as net, calculated net*2 as twice, calculated net*3 as triple
        from src group by id;
      quit;
    ]],true)
    assert.matches('%.agg%(.-%.withColumns%(%s*{.-"twice":.-"triple":',code)
    assert.is_nil(code:find('.select(',1,true),code)
    code=compile([[
      proc sql;create table grouped as
        select id,count(*) as n,rand('uniform') as draw,calculated draw as copy
        from src group by id;
      quit;
    ]],true)
    local _,calls=code:gsub('F%.rand%(','')
    assert.equals(1,calls,code)
    assert.matches('%.agg%(.-%.withColumn%(.-F%.rand%(',code)
  end)

  it('reuses a single random draw in WHERE, nested CALCULATED references and SELECT *',function()
    local code,tables,sql=compile([[
      proc sql;create table sample as
        select *,rand('uniform') as u,calculated u+1 as v from src where calculated v<1.5;
      quit;
    ]],true)
    assert.equals(5,#tables[1].columns)
    local _,calls=code:gsub('F%.rand%(','')
    assert.equals(1,calls,code)
    assert.matches('F%.rand%(%).-%.filter%(',code)
    local _,draws=sql[1].sql:gsub('RAND%(','')
    assert.equals(1,draws,sql[1].sql)
  end)

  it('keeps grouped CALCULATED dependency chains linear in emitted code size',function()
    local fields={'id','sum(x) as b0'}
    for i=1,12 do
      local prev='calculated b'..(i-1)
      fields[#fields+1]=prev..'+'..prev..' as b'..i
    end
    local code=compile('proc sql; create table result as select '..table.concat(fields,',')..
      ' from src group by id having calculated b12>0;quit;',true)
    local _,calls=code:gsub('F%.sum%(','')
    assert.equals(1,calls)
    assert.is_true(#code<10000)
  end)

  it('shares draws across hidden ORDER BY keys, membership joins and HAVING',function()
    for _,query in ipairs{
      "id,rand('uniform') as x,calculated x as copy from src order by s",
      "distinct rand('uniform') as x,calculated x as copy from src order by id",
      "id,rand('uniform') as u from src where calculated u in (select x from ref)",
      "id,rand('uniform') as u,count(*) as n from src group by id having calculated u<0.5",
      "id,rand('uniform') as u,calculated u as copy,sum(x) as n from src",
    } do
      local code=compile('proc sql;create table dst as select '..query..';quit;',true)
      local _,calls=code:gsub('F%.rand%(','')
      assert.equals(1,calls,code)
    end
  end)

  it('keeps independent random producers distinct when ordering by an explicit alias',function()
    local code=compile([[
      proc sql;create table dst as
        select rand('uniform') as u, rand('uniform') as v, calculated v as copy
        from src order by v;quit;
    ]],true)
    local _,calls=code:gsub('F%.rand%(','')
    assert.equals(2,calls,code)
    assert.matches('.orderBy(F.col("v")',code,1,true)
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
