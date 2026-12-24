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
local columns={{name='id',type='numeric'},{name='x',type='numeric'},
  {name='s',type='character',length=12}}
local function compile(sql,mode)
  local python=mode~='spark'
  return compiler.transpile('proc sql; '..sql..' quit;',{
    dialect=python and 'pyspark' or 'spark',
    spark_lazy_work=python and mode~='strict',spark_native_inputs=python and mode~='strict',
    standalone=python,missing_policy='collapse',
    schema_provider={src=columns,ref=columns,short={{name='s',type='character',length=2}}},
  })
end

local function generated(source,mode)
  local r=compile(source,mode)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  if mode~='spark' then
    assert.is_nil(r.sql.python:find('sas_runtime',1,true))
    assert.is_nil(r.sql.python:find('addPyFile',1,true))
  end
  return r.sql
end

describe('PROC SQL existence, patterns and corresponding unions',function()
  it('uses duplicate-safe joins, including reversed correlations and SAS missing comparisons',function()
    local sql=generated([[
      create table matching as select * from src t where exists
        (select 1 from ref r where r.id=t.id and r.s=t.s and r.x>0);
      create table missing as select t.* from src t where not exists
        (select * from ref r where t.id=r.id and r.x<t.x);
    ]])
    assert.matches('"left_semi"',sql.python,1,true)
    assert.matches('"left_anti"',sql.python,1,true)
    assert.matches('SAS.text_eq(',sql.python,1,true)
    assert.matches('eqNullSafe(',sql.python,1,true)
    assert.matches('LEFT SEMI',sql.statements[1].sql,1,true)
    assert.matches('LEFT ANTI',sql.statements[2].sql,1,true)
    for _,table in ipairs(sql.output_manifest.tables) do assert.equals(3,#table.columns) end
  end)

  it('keeps helper fields private under OR, nested NOT and uncorrelated subqueries',function()
    local sql=generated([[
      create table optional as select * from src t where x=0 or not exists
        (select s from ref r where r.s=t.s);
      create table nested as select * from src t where not (x=1 or exists
        (select 1 from ref r where r.id=t.id));
      create table global as select * from src where exists (select 1 from ref where x>0);
    ]])
    assert.matches('.distinct()',sql.python,1,true)
    assert.matches('.crossJoin(',sql.python,1,true)
    for i,table in ipairs(sql.output_manifest.tables) do
      assert.equals(3,#table.columns)
      assert.is_nil(sql.statements[i].sql:find('SELECT%s+%*'))
    end
  end)

  it('retains link columns through shadowed aliases and joined wildcard projections',function()
    local sql=generated([[
      create table projected as select * from src t where exists
        (select i.x+1 as x, calculated x+1 as x2 from ref i where i.id=t.id);
      create table joined as select * from src t where exists
        (select * from src a join ref b on a.id=b.id where b.id=t.id and b.x<>t.x);
    ]])
    assert.matches('F.col("i.id")',sql.python,1,true)
    assert.matches('LEFT SEMI',sql.statements[2].sql,1,true)
  end)

  it('generates SQL and Spark Columns for escaped, dynamic and negated patterns',function()
    local source=[[
      create table patterns as select x from src where
        s like 'UP%' or s not like 'A!_%' escape '!' or s like s;
    ]]
    for _,mode in ipairs{'idiomatic','strict','spark'} do
      local sql=generated(source,mode)
      local text=sql.statements[1].sql:gsub('%s+', ' ')
      assert.matches(" LIKE 'UP%'",text,1,true)
      assert.matches(" NOT LIKE 'A!_%' ESCAPE '!'",text,1,true)
      assert.matches("REPLACE(",text,1,true)
      if mode=='idiomatic' then
        assert.matches('F.like(',sql.python,1,true)
        assert.matches('F.replace(',sql.python,1,true)
      end
    end
  end)

  it('aligns names, widens text and preserves earlier distinct boundaries',function()
    local sql=generated([[
      create table a as select id, x, s from src union corr select s, id from ref;
      create table b as select s from short union all corresponding select id,s from ref order by s;
      create table c as select id,x from src outer union corr select s,id from ref;
      create table d as select id,x from src union select id,x from ref
        union all corr select id,s from ref;
    ]])
    local tables=sql.output_manifest.tables
    assert.equals('id',tables[1].columns[1].name)
    assert.equals('s',tables[1].columns[2].name)
    assert.equals(2,#tables[1].columns)
    assert.equals(12,tables[2].columns[1].sas.length)
    assert.equals(3,#tables[3].columns)
    assert.equals('s',tables[3].columns[3].name)
    assert.equals(1,#tables[4].columns)
    assert.matches('UNION ALL',sql.statements[3].sql,1,true)
    assert.matches('RTRIM(COALESCE(',sql.statements[1].sql,1,true)
    assert.matches('CAST(NULL AS DOUBLE)',sql.statements[3].sql,1,true)
    assert.matches('SAS.align_column_schema(',sql.python,1,true)
  end)

  it('rejects invalid links, escape clauses, ambiguous keys and incompatible unions',function()
    for _,query in ipairs{
      "select s from src where id like 'A%'",
      "select s from src where s like 'A!' escape '!'",
      "select s from src where s like 'A%' escape '!!'",
      "select s from src where s like s escape '!'",
      'select * from src t where exists(select count(*) from ref r where r.id=t.id)',
      'select * from src t where x=0 or exists(select 1 from ref r where r.x>t.x)',
      'select * from src t where exists(select 1 from ref r where r.x=t.z)',
      'select id from src union corr select s from ref',
      'select id from src union corr select s as id from ref',
      'select id from src outer union select s from ref',
    } do
      local r=compile(query..';')
      assert.is_false(r.ok,query)
      assert.is_nil(r.sql)
    end
  end)
end)
