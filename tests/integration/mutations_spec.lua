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
local fields={{name='id',type='numeric'},{name='code',type='character',length=4}}
local function compile(source,profile)
  return compiler.transpile(source,{dialect='pyspark',spark_profile=profile or 'minio-delta',
    spark_lazy_work=not profile,spark_fidelity='idiomatic',
    schema_provider={src=fields,base=fields,['mart.base']=fields,
      extra={{name='id',type='character',length=5},{name='code',type='character',length=10},
        {name='other',type='numeric'}}}})
end
local function ok(source,profile)
  local r=compile(source,profile)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  assert.is_true(r.sql.requires_python)
  return r.sql.python,r.sql.output_manifest.tables
end

describe('Table mutations',function()
  it('tracks renamed, removed and recreated members across RUN groups',function()
    local job,tables=ok([[
      data a b c;set src;run;
      proc datasets lib=work nolist nowarn;delete a / memtype=data;run;change b=d;quit;
      proc delete data=work.c work.missing;run;
      proc sql;drop table d, nonexistent;quit;
      proc append base=d data=src;run;
    ]])
    assert.equals(1,#tables)
    assert.equals('d',tables[1].name_parts[1])
    assert.matches('df_d = df_b',job,1,true)
    assert.is_nil(job:find('tables.drop',1,true))
  end)

  it('resolves qualified WORK members against bare input metadata',function()
    local job=ok([[
      proc datasets library=work;
        change src=renamed;
      quit;
      proc sql;select * from renamed;quit;
    ]])
    assert.matches('df_renamed = df_src',job,1,true)
    assert.matches('queries.append(df_renamed)',job,1,true)
  end)

  it('restricts KILL to the current job and blocks stale reads',function()
    local job,tables=ok('data x;set src;run;proc datasets library=work kill nolist;run;quit;')
    assert.equals(0,#tables)
    assert.matches('return {}, queries',job,1,true)
    assert.is_false(compile('proc datasets lib=mart kill;quit;').ok)
    assert.is_false(compile('proc datasets lib=work kill;quit;','minio-delta').ok)
    for _,source in ipairs{
      'proc datasets library=work kill;quit;', 'proc delete data=src;run;',
      'proc sql;drop table src;quit;', 'proc datasets;change src=renamed;quit;'
    } do assert.is_false(compile(source..'data x;set src;run;').ok,source) end
  end)

  it('forces mismatches explicitly and allows missing BASE metadata',function()
    assert.is_false(compile('proc append base=base data=extra;run;').ok)
    local job=ok('proc append base=base data=extra force;run;')
    for _,part in ipairs{'SAS-APPEND-FORCE','id set to missing','code truncated','other dropped','SAS.char_pad'} do
      assert.matches(part,job,1,true)
    end
    job=ok('proc append base=created data=src;run;proc sql;select id from created;quit;')
    assert.is_nil(job:find('io.read("created")',1,true))
  end)

  it('checks SQL mutations and propagates ALTER descriptors',function()
    local job=ok([[
      proc sql;
        alter table base add score numeric, note char(10);
        alter table base modify note length=3;
        insert into base set score=2,note='ok';
        insert into base (code,id) select code,id from src;
        update base set score=id+1 where id is not missing;
        delete from base where score < 0;
        alter table base drop code, id;
        select note,score from base;
      quit;
    ]])
    assert.matches('.unionByName(',job,1,true)
    assert.matches('.withColumns(',job,1,true)
    assert.matches('.filter(',job,1,true)
    assert.matches('.drop("code", "id")',job,1,true)
  end)

  it('uses Delta transactions and explicit catalog targets',function()
    for _,profile in ipairs{'minio-delta',false} do
      local job=ok([[
        proc sql;
          insert into mart.base (id) values(1) values(2);
          update mart.base set code='a';
          delete from mart.base;
        quit;
        proc datasets lib=mart;change base=renamed;quit;
        proc sql;drop table mart.renamed;quit;
      ]],profile or nil)
      for _,part in ipairs{'append_run_id','tables.insert(','tables.update(','tables.delete(',
          'tables.rename(','tables.drop('} do assert.matches(part,job,1,true) end
    end
  end)

  it('protects replay of replacements for all persistent INSERT targets',function()
    local source=[[
      data mart.new; set src; run;
      proc sql; insert into mart.new select * from src; quit;
    ]]
    assert.matches('io.protect_replacements(append_run_id, ["mart.new"])',ok(source),1,true)
    assert.matches('sas.protect_replacements(append_run_id, ["mart.new"])',ok(source,'minio-delta'),1,true)
    local work=ok('proc sql; insert into base select * from src; quit;')
    assert.is_nil(work:find('protect_replacements',1,true))
    assert.is_nil(work:find('append_run_id',1,true))
  end)

  it('pins a catalog input before DROP and each subsequent version used by lazy queries',function()
    local job=ok([[
      data before; set mart.base; run;
      proc sql;
        update mart.base set id=id+1;
        select * from mart.base;
        drop table mart.base;
      quit;
      data copy; set before; run;
    ]])
    local last=0
    for _,part in ipairs{'io.snapshot_inputs(["mart.base"])','io.read("mart.base")','tables.update(',
        'tables.snapshot(','queries.append(','tables.drop('} do
      last=assert(job:find(part,last+1,true),part)
    end
    local local_only=ok('data x; set src; run; proc delete data=x; run;')
    assert.is_nil(local_only:find('snapshot',1,true))
  end)

  it('binds sources before persistent joined INSERT and refreshes reads after mutation',function()
    local job=ok([[
      proc sql;
        insert into mart.base (id, code)
          select a.id, b.code from src a inner join base b on a.id=b.id;
        select a.id, b.code from src a inner join base b on a.id=b.id;
      quit;
    ]],'minio-delta')
    local call=assert(job:find('tables.insert(',1,true))
    for _,name in ipairs{'src','base'} do
      local binding='df_'..name..' = spark.table('
      assert.is_true(assert(job:find(binding,1,true))<call)
      assert.is_truthy(job:find(binding,call+1,true))
    end
  end)

  it('preserves BIGINT reference IDs in SELECT, VALUES and UPDATE',function()
    local cols={{name='id',type='numeric',semantic_kind='reference_id'}}
    local r=compiler.transpile([[
      proc sql;
        insert into base select * from src;
        insert into base(id) values(9007199254740993) values(-9007199254740993);
        update base set id=id;
      quit;
    ]],{dialect='pyspark',spark_lazy_work=true,schema_provider={base=cols,src=cols}})
    assert.is_true(r.ok)
    assert.matches('F.lit(9007199254740993)',r.sql.python,1,true)
    assert.matches('F.lit(-9007199254740993)',r.sql.python,1,true)
    local _,casts=r.sql.python:gsub('cast%("bigint"%)','')
    assert.equals(4,casts)
  end)

  it('rejects unsafe, incomplete and incompatible operations',function()
    for _,source in ipairs{
      'proc delete data=src:;run;', 'proc datasets;delete _all_;quit;',
      'proc datasets;change src=base;quit;', 'proc datasets;change src;quit;',
      'proc datasets;delete src / memtype=view;quit;', 'proc datasets;save src;quit;',
      'proc sql;delete from base where ;quit;', 'proc sql;update base set x=0;quit;',
      'proc sql;update base set id=1,id=2;quit;', 'proc sql;update base set code=1;quit;',
      'proc sql;insert into base values(1);quit;', 'proc sql;insert into base(id) select code from src;quit;',
      'proc sql;alter table base drop code;select code from base;quit;',
      'proc sql;alter table base drop id,code;quit;', 'proc sql;alter table base add id num;quit;',
      'proc sql;alter table base modify id char(8);quit;'
    } do assert.is_false(compile(source).ok,source) end
  end)
end)
