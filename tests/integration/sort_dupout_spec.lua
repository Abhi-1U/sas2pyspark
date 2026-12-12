local compiler=require('sas2pyspark')

describe('PROC SORT alternative output',function()
  local function compile(source,opts)
    opts=opts or {}
    opts.dialect=opts.dialect or 'pyspark'
    opts.schema_provider={src={{name='seq',type='numeric'},{name='id',type='numeric'},
      {name='label',type='character',length=12},{name='__sas_sort_window',type='numeric'}}}
    opts.observation_order=opts.observation_order or {
      src={key='seq',stable=true,unique=true,source='metadata',synthetic=true}}
    return compiler.transpile(source,opts)
  end
  local function ok(result)
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    return result.sql
  end

  it('treats TAGSORT as a Spark execution hint with an explicit warning',function()
    local base='proc sort data=src out=kept%s;by id;run;'
    for _,target in ipairs{'spark','pyspark'} do
      local tagged=compile(base:format(' tagsort'),{dialect=target})
      assert.equals(ok(compile(base:format(''),{dialect=target})).statements[1].sql,
        ok(tagged).statements[1].sql)
      assert.equals('SEM-SORT-TAGSORT',tagged.diagnostics[1].code)
      assert.equals('warning',tagged.diagnostics[1].severity)
    end
  end)

  it('projects each branch separately and makes the duplicate schema available downstream',function()
    local source=[[
      proc sort data=src out=kept(drop=seq) nodupkey
        dupout=work.extras(keep=seq id rename=(seq=original));
        by descending id;
      run;
      proc sort data=work.extras out=again nodupkey; by id; run;
    ]]
    for _,target in ipairs{'spark','pyspark'} do
      local job=ok(compile(source,{dialect=target}))
      assert.equals(3,#job.statements)
      assert.equals(3,#job.output_manifest.tables)
      assert.equals('original',job.output_manifest.tables[2].columns[1].name)
      assert.equals(2,#job.output_manifest.tables[2].columns)
      assert.matches('WHERE `__sas_sort_window_` = 1',job.statements[1].sql,1,true)
      assert.matches('WHERE `__sas_sort_window_` <> 1',job.statements[2].sql,1,true)
      assert.matches('`__sas_sort_input`.`original` ASC',job.statements[3].sql,1,true)
    end
  end)

  it('shares one ranking for both outputs and releases it in generated Python',function()
    for _,profile in ipairs{'generic','minio-delta','minio-hive'} do
      local job=ok(compile('proc sort data=src out=kept dupout=dups nodupkey;by id;run;',
        {spark_profile=profile,spark_fidelity='idiomatic'}))
      assert.equals(1,select(2,job.python:gsub('ROW_NUMBER%(%)','')))
      assert.matches('duplicate_rows = ranked_rows.filter',job.python,1,true)
      assert.matches('ranked_rows.unpersist()',job.python,1,true)
      assert.matches('dups',job.python,1,true)
    end
  end)

  it('splits on the adjacent-record flag for NODUPRECS',function()
    local job=ok(compile('proc sort data=src out=kept noduprecs dupout=dups;by _all_;run;'))
    assert.matches('LAG(1)',job.statements[2].sql,1,true)
    assert.matches('WHERE `__sas_sort_window_` <> 1',job.statements[2].sql,1,true)
  end)

  it('rejects ambiguous outputs and requires deterministic deduplication',function()
    local function rejects(options,code,opts)
      local result=compile('proc sort data=src out=kept '..options..';by id;run;',opts)
      assert.is_false(result.ok)
      assert.equals(code,result.diagnostics[1].code)
    end
    rejects('dupout=bad','SEM-SORT-DUPOUT')
    rejects('nodupkey dupout=work.KEPT','SEM-OVERWRITE')
    rejects('nodupkey dupout=src','SEM-OVERWRITE')
    rejects('nodupkey dupout=a dupout=b','SEM-SORT-OPTION')
    rejects('nodupkey dupout=a','SEM-ORDER-REQUIRED',{observation_order={}})
    rejects('nodupkey dupout=a','SEM-SORT-OPTION',{dialect='postgres'})
  end)
end)
