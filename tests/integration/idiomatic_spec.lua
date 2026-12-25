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
local metadata=require('sas2pyspark.spark_metadata_csv')
local schema={['work.orders']={{name='id',type='numeric'},{name='amount',type='numeric'}}}

local function generate(source,mode,options)
  options=options or {}
  options.dialect='pyspark'
  options.schema_provider=schema
  options.spark_fidelity=mode
  local result=compiler.transpile(source,options)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

local source=[[
data report;
  set orders;
  scratch=amount;
  unused=round(amount+400, 0.05);
  total=round(scratch*1.2, 0.01);
  duplicate=round(scratch*1.2, 0.01);
  if amount>10 then band=1;
  else if amount>5 then band=2;
  else band=3;
  drop scratch unused;
run;]]

describe('PROC SQL terminators',function()
  local sql='proc sql; create table tmp as select id from orders; '
  local next_step=' data result; set tmp; run;'
  it('accepts RUN and optional RUN after QUIT only in idiomatic mode',function()
    local expected=generate(sql..'quit;'..next_step,'idiomatic')
    for _,ending in ipairs{'run;', 'QUIT;RUN;', 'quit; /* done */ RuN ;'} do
      assert.equals(expected,generate(sql..ending..next_step,'idiomatic'))
      assert.equals(generate(sql..'quit;','idiomatic'),generate(sql..ending,'idiomatic'))
      assert.is_false(compiler.transpile(sql..ending,{dialect='pyspark',
        spark_fidelity='strict',schema_provider=schema}).ok)
    end
  end)
  it('leaves subsequent SQL steps and macro expansion intact',function()
    local tail=' libname fd "/tmp/fd"; proc sql; create table final as select id from tmp; quit;'
    assert.equals(generate(sql..'quit;'..tail,'idiomatic'),generate(sql..'run;'..tail,'idiomatic'))
  end)
  it('still requires a complete terminator',function()
    for _,ending in ipairs{'', 'run', 'quit; run', 'quit; run extra;'} do
      assert.is_false(compiler.transpile(sql..ending,{dialect='pyspark',
        spark_fidelity='idiomatic',schema_provider=schema}).ok)
    end
  end)
end)

describe('PySpark fidelity',function()
  it('preserves native input columns while respecting SET projections',function()
    local job=generate([[
      data copied; set orders; run;
      data changed; set orders; old=amount; amount=amount+1; run;
      data subset; set orders(keep=id); run;
    ]],'idiomatic',{spark_native_inputs=true})
    assert.matches('df_copied = rows\n',job,1,true)
    assert.matches('df_changed = rows.withColumns({',job,1,true)
    assert.matches('df_subset = rows.select(F.col("id"))',job,1,true)
    assert.is_nil(job:find('F.col("id").cast',1,true))
  end)

  it('keeps qualified SQL stars for trusted Spark tables',function()
    local job=generate([[
      proc sql;
      create table joined as select a.*, b.amount as other
      from orders a left join orders b on a.id=b.id;
      quit;
    ]],'idiomatic',{spark_native_inputs=true})
    assert.matches('.select("a.*", F.col("b.amount").alias("other"))',job,1,true)
  end)

  it('uses the same physical tables across PROC SQL alias swaps',function()
    local sql=[[
      proc sql;
      create table first as select T1.*, T2.amount as other
      from work.orders T1 left join work.prices T2 on T1.id=T2.id;
      quit;
      proc sql;
      create table second as select T3.*, T1.amount as other
      from work.orders T3 left join work.prices T1 on T3.id=T1.id;
      create table third as select T3.*, put(T1.amount,z5.) as other
      from work.orders T3 left join work.prices T1 on T3.id=T1.id;
      quit;
    ]]
    local cols=schema['work.orders']
    for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
      local r=compiler.transpile(sql,{dialect='pyspark',spark_profile=profile,
        spark_fidelity='idiomatic',spark_native_inputs=true,
        schema_provider={['work.orders']=cols,['work.prices']=cols}})
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      local job=r.sql.python
      local _,reads=job:gsub('spark%.table%(', '')
      assert.equals(2,reads)
      assert.matches('df_work_orders.join(df_work_prices',job,1,true)
      assert.matches('"orders.*", F.col("prices.amount").alias("other")',job,1,true)
      assert.matches('SAS.put(F.col("prices.amount"), "Z5.")',job,1,true)
      assert.is_nil(job:find('.alias("T',1,true))
      assert.is_nil(job:find('T3.',1,true))
    end
  end)

  it('retains distinct qualifiers for identical member names and dynamic sources',function()
    local cols=schema['work.orders']
    local r=compiler.transpile([[
      %let src=orders;
      proc sql;
      create table different as select a.*, b.amount as other
      from work.orders a left join hist.orders b on a.id=b.id;
      create table dynamic as select t1.*, t2.amount as other
      from work.&src t1 left join work.prices t2 on t1.id=t2.id;
      quit;
    ]],{dialect='pyspark',spark_profile='generic',spark_fidelity='idiomatic',
        spark_native_inputs=true,retain_macros=true,
        schema_provider={['work.orders']=cols,['hist.orders']=cols,['work.prices']=cols}})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local job=r.sql.python
    assert.matches('df_work_orders.alias("a")',job,1,true)
    assert.matches('df_hist_orders.alias("b")',job,1,true)
    assert.matches('spark.table("work." + sas_src).transform(SAS.declared_input, ["id", "amount"], "orders").alias("orders")',job,1,true)
  end)

  it('keeps joined wildcards through DISTINCT, preserved ordering and quarterly INTNX',function()
    local joins=[[
      from orders T1 left join orders T2 on T1.id=T2.id
      left join orders T3 on T1.id=T3.id]]
    local distinct='proc sql; create table joined as select distinct T1.*, T2.amount as second, T3.amount as third '
      ..joins..'; quit;'
    local ordered='proc sql; create table joined as select T1.*, T2.amount as second, T3.amount+1 as third '
      ..joins..' order by second; quit;'
    local quarterly='proc sql; create table joined as select T1.*, T2.amount as second, put(intnx("qtr",T3.amount,1),date9.) as third '
      ..joins..'; quit;'
    for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
      local function trusted(sql)
        return generate(sql,'idiomatic',{spark_profile=profile,spark_native_inputs=true,spark_write_order='preserve'})
      end
      local job=trusted(distinct)
      assert.matches('"T1.*"',job,1,true)
      assert.matches('.distinct()',job,1,true)
      assert.is_nil(job:find('F.col("T1.amount")',1,true))
      assert.is_nil(job:find('F.col("amount").cast',1,true))
      job=trusted(ordered)
      assert.matches('"T1.*"',job,1,true)
      assert.matches('.orderBy(',job,1,true)
      assert.matches('F.col("third").cast',job,1,true)
      job=trusted(quarterly)
      assert.matches('"T1.*"',job,1,true)
      assert.is_nil(job:find('Spark SQL fallback',1,true))
      assert.matches('SAS.put(SAS.intnx("qtr"',job,1,true)
    end
    assert.is_nil(generate(distinct,'idiomatic',{spark_native_inputs=false}):find('"T1.*"',1,true))
    assert.matches('SAS.intnx(',generate(quarterly,'idiomatic',{spark_native_inputs=false}),1,true)
  end)

  it('keeps WORK lazy across DataFrames, quarterly INTNX and permanent outputs',function()
    local job=generate([[
      data priced; set work.orders; net=amount*2; run;
      proc sql;
        create table work.formatted as
        select a.*, put(intnx("qtr",a.net,1),date9.) as code from priced a;
        select * from work.formatted;
      quit;
      data reports.sales; set formatted; run;
    ]],'idiomatic',{spark_lazy_work=true,spark_native_inputs=true})
    for _,fragment in ipairs{'df_orders = io.read("orders")','df_priced = df_orders.withColumn',
        'df_formatted = (', 'df_priced.alias("a")', 'SAS.put(SAS.intnx("qtr"',
        'queries.append(df_formatted)','df_reports_sales = df_formatted','io.write(df_reports_sales, "reports.sales")',
        'return {"formatted": io.output_frame(df_formatted), "priced": df_priced}, queries','--inputs','--outputs'} do
      assert.matches(fragment,job,1,true)
    end
    for _,fragment in ipairs{'frames[', 'DataFrameStore', 'spark.table(', 'saveAsTable(', 'CREATE TABLE', 'sas.write(', '.persist()'} do
      assert.is_nil(job:find(fragment,1,true),fragment)
    end
  end)

  it('chains named DataFrames through multiple DATA outputs, sort and PROC MEANS',function()
    local job=generate([[
      data work.x work.y; set work.orders;
        if amount>2 then output work.x; else output work.y;
      run;
      proc sort data=work.x out=work.sorted; by id; run;
      proc means data=work.sorted noprint; var amount; output out=summary sum=total; run;
    ]],'idiomatic',{spark_lazy_work=true})
    assert.matches('df_sorted = df_x\n',job,1,true)
    assert.matches('rows = df_sorted',job,1,true)
    assert.matches('summary = rows.agg(',job,1,true)
    assert.matches('df_summary = result',job,1,true)
    assert.is_nil(job:find('spark.sql(',1,true))
    assert.is_nil(job:find('sas.write(',1,true))
    assert.is_nil(job:find('spark.table(',1,true))
  end)

  it('keeps long WORK pipelines inline by default and allows named transformations on request',function()
    local source=[[
      data seed; amount=1; run;
      data high low; set orders; if amount>5 then output high; else output low; run;
      data combined; set high low; run;
      proc sql; select * from combined; quit;
      data reports.output; set combined; run;
    ]]
    local flat=generate(source,'idiomatic',{spark_lazy_work=true})
    assert.is_nil(flat:find('def build_',1,true))
    assert.matches('df_high = shared.filter(',flat,1,true)
    assert.matches('queries.append(df_combined)',flat,1,true)
    local job=generate(source,'idiomatic',{spark_lazy_work=true,spark_step_functions=true})
    local functions,run=job:match('^(.-)\ndef run%((.*)$')
    assert.matches('def build_seed(spark):',functions,1,true)
    assert.matches('def build_high_and_low(df_orders):',functions,1,true)
    assert.matches('# SAS line 2: DATA step -> high, low',functions,1,true)
    assert.matches('return df_high, df_low',functions,1,true)
    assert.is_nil(functions:find('io.write(',1,true))
    assert.matches('df_high, df_low = build_high_and_low(df_orders)',run,1,true)
    assert.matches('df_combined = build_combined(df_high, df_low)',run,1,true)
    assert.matches('queries.append(df_combined)',run,1,true)
    assert.matches('io.write(df_reports_output, "reports.output")',run,1,true)
    assert.is_nil(run:find('shared.filter(',1,true))
  end)

  it('preserves explicit macro arguments and versions across repeated WORK updates',function()
    local job=generate([[
      %let unit=0.01;
      %let period=mdy(3,31,2025);
      data a; set orders; y=round(amount,&unit); run;
      data b; set a; d=&period; run;
      data b; set b; x=y+1; run;
      data b; set b; x=x*2; run;
    ]],'idiomatic',{spark_lazy_work=true,retain_macros=true,standalone=true,spark_step_functions=true})
    assert.is_nil(job:find('from sas_runtime',1,true))
    assert.matches('def build_a(df_orders, sql_parameters):',job,1,true)
    assert.matches('def build_b_v1(df_a, sas_period):',job,1,true)
    assert.matches('def update_b_v2(df_b_v1):',job,1,true)
    assert.matches('def update_b(df_b_v2):',job,1,true)
    assert.matches([[df_a = build_a(df_orders, sql_parameters)
    df_b_v1 = build_b_v1(df_a, sas_period)
    df_b_v2 = update_b_v2(df_b_v1)
    df_b = update_b(df_b_v2)]],job,1,true)
  end)

  it('binds each input once for self joins and keeps literal text out of dependencies',function()
    local job=generate([[
      data a; set orders; label="df_phantom spark.sql"; run;
      proc sql;
        create table b as select x.*, y.amount as other from a x left join a y on x.id=y.id;
        create table c as select * from b;
        create table d as select * from c;
      quit;
    ]],'idiomatic',{spark_lazy_work=true,spark_step_functions=true})
    assert.matches('def build_a(df_orders):',job,1,true)
    assert.matches('def build_b(df_a):',job,1,true)
    assert.matches('df_b = build_b(df_a)',job,1,true)
  end)

  it('leaves small and captured macro pipelines inline',function()
    local steps=[[
      data a; set orders; price=amount*2; run;
      data b; set a; run;
      data c; set b; run;
    ]]
    local small=generate(steps,'idiomatic',{spark_lazy_work=true})
    assert.is_nil(small:find('def build_a(',1,true))
    local capture=generate(steps..[[
      proc sql noprint; select max(id) into :n from c; quit;
      data d; set c; if id=&n; run;
    ]],'idiomatic',{spark_lazy_work=true})
    assert.is_nil(capture:find('def build_a(',1,true))
    assert.matches('macro_numbers[1]',capture,1,true)
  end)

  it('passes the Spark session to SQL fallback steps while leaving aliases inline',function()
    local job=generate([[
      data a; set orders; run;
      proc contents data=a out=cols(keep=name varnum) noprint; run;
      proc compare base=orders compare=a out=diffs outbase outcomp; id id; run;
      data b; set cols; run;
    ]],'idiomatic',{spark_lazy_work=true,spark_step_functions=true})
    assert.is_nil(job:find('def build_a(',1,true))
    assert.matches('def build_cols(spark, df_a):',job,1,true)
    assert.matches('df_diffs = spark.sql(',job,1,true)
    assert.matches('df_cols = build_cols(spark, df_a)',job,1,true)
    assert.matches('df_diffs = build_diffs(spark, df_a, df_orders)',job,1,true)
  end)

  it('reuses one input and separates colliding library and WORK variable names',function()
    local job=generate([[
      data work.a; set orders; x=amount+1; run;
      data b; set work.a; y=x+2; run;
      data work.lib_orders; set b; run;
      data lib.orders; set work.orders; run;
      proc sql;
        create table joined as select x.*, y.amount as other
        from work.lib_orders x left join lib.orders y on x.id=y.id;
      quit;
    ]],'idiomatic',{spark_lazy_work=true,spark_native_inputs=true})
    local _,count=job:gsub('io%.read%(', '')
    assert.equals(1,count)
    for _,fragment in ipairs{'df_a = df_orders.withColumn','df_b = df_a.withColumn',
        'df_lib_orders = df_b','df_lib_orders_2 = df_orders','df_joined = (',
        'df_lib_orders.alias("lib_orders")','df_lib_orders_2.alias("orders")'} do
      assert.matches(fragment,job,1,true)
    end
  end)

  it('leaves strict defaults unchanged for every profile',function()
    for _,profile in ipairs({'generic','minio-hive','minio-delta'}) do
      assert.equals(generate(source,nil,{spark_profile=profile}),generate(source,'strict',{spark_profile=profile}))
      local job=generate(source,'idiomatic',{spark_profile=profile})
      assert.matches('col_total = F.round(',job,1,true)
      assert.matches('.when(',job,1,true)
      assert.matches('"duplicate": col_total.cast("double")',job,1,true)
      assert.matches('SAS.finite(',job,1,true)
      for _,text in ipairs({'if_condition','unused','scratch','400','Spark SQL fallback'}) do
        assert.is_nil(job:find(text,1,true),text)
      end
    end
  end)

  it('respects construct overrides, units and declared facts',function()
    local facts=metadata.order('dataset,nonnull,unique_by\norders,amount|id,id\n','order.csv')
    local job=generate(source,'idiomatic',{spark_rounding='strict',observation_order=facts})
    assert.matches('SAS.round(',job,1,true)
    assert.is_nil(job:find('F.coalesce',1,true))
    job=generate(source,'idiomatic',{spark_arithmetic='strict'})
    assert.matches('F.round(SAS.finite(',job,1,true)
    job=generate('data a;set orders; y=round(amount,0.03);z=round(amount,id);run;','idiomatic')
    assert.matches('SAS.round(',job,1,true)
    assert.is_nil(job:find('F.round(',1,true))
    job=generate('%let unit=0.01;data a;set orders;y=round(amount,&unit);run;','idiomatic',{spark_profile='minio-hive'})
    assert.matches('SAS.round_native(F.col("amount"), sql_parameters["sas_unit"])',job,1,true)
  end)

  it('keeps versioned reads and shares split outputs',function()
    local job=generate([[
      data high low;set orders;
      before=amount;amount=amount+1;
      if amount>0 then output high;else output low;
      run;]],'idiomatic')
    assert.matches('F.col("amount").alias("before")',job,1,true)
    assert.matches('col_amount.alias("amount")',job,1,true)
    assert.matches('.persist()',job,1,true)
    assert.matches('shared.unpersist()',job,1,true)
    assert.equals(2,select(2,job:gsub('shared%.filter','')))
  end)

  it('preserves survivor ordering and optional write ordering',function()
    local sort='proc sort data=orders out=sorted nodupkey;by amount;run;'
    local opts={observation_order={['work.orders']={key='id',stable=true,unique=true,source='metadata'}}}
    local job=generate(sort,'idiomatic',opts)
    assert.matches('Window.partitionBy(',job,1,true)
    assert.equals(1,select(2,job:gsub('%.orderBy%(','') ))
    opts.spark_write_order='preserve'
    assert.equals(2,select(2,generate(sort,'idiomatic',opts):gsub('%.orderBy%(','') ))
  end)

  it('uses Columns for PROC SQL and retains result ordering',function()
    local job=generate('proc sql;select id,round(amount,0.1) as fee from orders order by id;quit;','idiomatic')
    assert.matches('F.round(',job,1,true)
    assert.matches('.orderBy(',job,1,true)
    assert.matches('queries.append(',job,1,true)
  end)

  it('rejects invalid modes and accepts reusable compiler overrides',function()
    assert.has_error(function() compiler.new{dialect='spark',spark_fidelity='idiomatic'} end)
    assert.has_error(function() generate(source,'permissive') end)
    assert.has_error(function() generate(source,'idiomatic',{spark_code_style='raw'}) end)
    local c=compiler.new{dialect='pyspark',spark_fidelity='idiomatic',schema_provider=schema}
    assert.equals(generate(source,nil),c:transpile(source,{spark_fidelity='strict'}).sql.python)
  end)
end)

describe('Idiomatic deployment metadata',function()
  it('reads non-null facts from schema CSV through typed input columns',function()
    local columns=require('sas2pyspark.schema_csv').parse(
      'libname,memname,name,type,length,varnum,nullable\nwork,orders,amount,numeric,8,1,false\n','s.csv')
    local r=compiler.transpile(source,{dialect='pyspark',spark_fidelity='idiomatic',schema_provider=columns})
    assert.is_true(r.ok)
    assert.is_nil(r.sql.python:find('F.coalesce',1,true))
  end)

  it('shares the clean Hive template with the installed runtime',function()
    local f=assert(io.open('sas_runtime/hive.py'))
    local line=f:read('l')
    while line and (line=='' or line:match('^#')) do line=f:read('l') end
    assert.equals('"""Hive deployment helpers generated from transpilers/minio_hive.lua."""',line)
    local body=f:read('a')
    f:close()
    assert.equals(require('sas2pyspark.transpilers.minio_hive')('',true),body)
  end)
end)

describe('Spark review regressions',function()
  it('renders both CASE forms and optional ELSE in every idiomatic profile',function()
    local sql=[[
      proc sql;
      create table banded as select id,
        case when amount<0 then 1 else 0 end as negative,
        case amount when 1 then 2 when 2 then 3 end as next_value
      from orders;
      quit;]]
    for _,profile in ipairs({'generic','minio-hive','minio-delta'}) do
      local job=generate(sql,'idiomatic',{spark_profile=profile})
      assert.matches('F.when(',job,1,true)
      assert.matches('.otherwise(',job,1,true)
      assert.matches('.when(',job,1,true)
    end
  end)

  it('keeps date and datetime cutoffs local to each compilation',function()
    local literals=require('sas2pyspark.lexer.literals')
    local source="data dates; d='01jan24'd; run;"
    for _,cutoff in ipairs({1950,1920,1950}) do
      local days=literals.sas_date_to_days(cutoff==1950 and 2024 or 1924,1,1)
      local job=generate(source,'strict',{spark_profile='generic',yearcutoff=cutoff})
      assert.matches(tostring(days),job,1,true)
      local stamp=literals.scan("'01jan24:00:00:01.5'dt",1,cutoff)
      assert.equals(days,stamp.value.days)
    end
    local leap=literals.scan("'29feb00'd",1,1900)
    assert.is_true(leap.invalid)
    assert.equals(1924,literals.scan("'01jan24'd",1).year)
  end)

  it('bounds array expansion before allocating members',function()
    for _,declaration in ipairs({
      'array a[1000000];',
      'array a[*] v1-v1000000;',
      'array a[1000000] _temporary_ (1000000*1);',
      'array a[1]; array b[4096];',
    }) do
      local result=compiler.transpile('data a; '..declaration..' run;',{
        dialect='pyspark',spark_fidelity='idiomatic',stop_after='analyze'})
      assert.is_false(result.ok)
      assert.equals('SEM-ARRAY',result.diagnostics[1].code)
      assert.matches('limit',result.diagnostics[1].message)
    end
  end)
end)

describe('Spark input safety',function()
  it('rejects malformed SQL-only regex delimiters and preserves valid escapes',function()
    for _,pattern in ipairs({'/[/', '/(abc/', '/a)/'}) do
      local result=compiler.transpile("data out; x=prxmatch('"..pattern.."','a'); run;",{dialect='spark'})
      assert.is_false(result.ok)
      assert.equals('FUNC-PRX',result.diagnostics[1].code)
    end
    for _,pattern in ipairs({'/[abc]/i', '/[(]/', '/\\[/', '/(a|b)/'}) do
      local result=compiler.transpile("data out; x=prxmatch('"..pattern.."','a'); run;",{dialect='spark'})
      assert.is_true(result.ok,pattern)
    end
  end)

  it('checks character initialization bytes and new columns across arrays',function()
    for _,body in ipairs({'array a[4096] $ 32767;', 'array a[513];',
        'array a[100] $ 2000; array b[100] $ 2000;'}) do
      local result=compiler.transpile('data out; '..body..' run;',{dialect='pyspark',stop_after='analyze'})
      assert.is_false(result.ok)
      assert.equals('SEM-ARRAY',result.diagnostics[1].code)
    end
    local ok=compiler.transpile('data out; array a[512] $ 512; run;',{dialect='pyspark',stop_after='analyze'})
    assert.is_true(ok.ok)
  end)
end)

describe('Deployment authentication',function()
  it('leaves S3A credential discovery to the deployment',function()
    local function check(body)
      assert.is_nil(body:find('MINIO_%u+_KEY'))
      assert.is_nil(body:find('fs.s3a.access.key',1,true))
      assert.is_nil(body:find('fs.s3a.secret.key',1,true))
      assert.is_nil(body:find('fs.s3a.aws.credentials.provider',1,true))
    end
    for _,profile in ipairs({'minio-hive','minio-delta'}) do
      for _,mode in ipairs({'strict','idiomatic'}) do
        check(generate(source,mode,{spark_profile=profile}))
      end
      check(generate(source,'strict',{spark_profile=profile,spark_code_style='clean'}))
    end
    for _,file in ipairs({'sas_runtime/hive.py','sas_runtime/session.py'}) do
      local f=assert(io.open(file))
      check(f:read('a'))
      f:close()
    end
  end)
end)

describe('Idiomatic SAS input and BY handling',function()
  local function compile(source,options)
    options=options or {}
    options.dialect='pyspark'
    options.spark_fidelity=options.spark_fidelity or 'idiomatic'
    options.schema_provider=options.schema_provider or schema
    return compiler.transpile(source,options)
  end

  local function diagnostic(result,code,severity)
    for _,d in ipairs(result.diagnostics) do
      if d.code==code and d.severity==severity then return end
    end
    error('Missing '..severity..' '..code)
  end

  it('trusts matching inputs by default and allows explicit casts',function()
    local src='data copied; set orders; run;'
    assert.matches('df_copied = rows\n',generate(src,'idiomatic'),1,true)
    assert.matches('F.col("id").cast',generate(src,'idiomatic',{spark_native_inputs=false}),1,true)
  end)

  local sort='proc sort data=work.orders; by id; run; '
  local flags=[[data flagged; set work.orders;
    if first.id then count=1; else count=0; final=last.id; by id; run;]]
  it('binds a late BY and warns when only the sort keys order tied rows',function()
    local result=compile(sort..flags)
    assert.is_true(result.ok)
    diagnostic(result,'SEM-BY-TIES','warning')
    local job=result.sql.python
    assert.matches('F.lag(',job,1,true)
    assert.matches('F.lead(',job,1,true)
    assert.is_nil(job:find('CAST(`amount`',1,true))
    local verified=compile(sort..flags,{observation_order={
      key='amount',source='metadata',stable=true,unique=true}})
    assert.is_true(verified.ok)
    assert.equals(1,#verified.diagnostics)
    diagnostic(verified,'SEM-SORT-LOGICAL','warning')
    diagnostic(compile(sort..flags,{spark_fidelity='strict'}),'SEM-ORDER-REQUIRED','error')
    diagnostic(compile(flags),'SEM-BY-SORT','error')
    diagnostic(compile(sort..flags:gsub('first%.id','first.amount',1)),'SEM-BY-REF','error')
    diagnostic(compile(sort..'data x; set orders; total+amount; by id; run;'),'SEM-ORDER-REQUIRED','error')
  end)

  it('orders flags by secondary sort columns excluded by SET',function()
    local result=compile([[
      proc sort data=orders; by id descending amount; run;
      data work.x; set orders(keep=id); flag=first.id; by id; run;]])
    assert.is_true(result.ok)
    assert.matches('desc_nulls_last()',result.sql.python,1,true)
    assert.equals(2,#result.semantic.output_schema['work.x'])
  end)

  it('binds flags before a late MERGE BY with a verified sequence',function()
    local result=compile('data x; merge orders ids; flag=first.id; by id; run;',{
      observation_order={sorted_by={'id'},unique_by={'id'},key='id',stable=true,unique=true,source='metadata'},
      schema_provider={['work.orders']=schema['work.orders'],['work.ids']={{name='id',type='numeric'}}}})
    assert.is_true(result.ok)
  end)

  it('merges scalar SQL summaries without external sort or uniqueness facts',function()
    local sql=[[
      proc sql; create table work.check_1 as
        select "CHECK_VALUE" as check, sum(amount) format=comma10.0 as order_sum from work.orders;
      quit;
      proc sql; create table work.check_2 as
        select "CHECK_VALUE" as check, sum(amount) format=comma10.0 as paid_sum from work.orders;
      quit;
      data work.recon; merge work.check_1 work.check_2; by check; run;]]
    local result=compile(sql)
    assert.is_true(result.ok)
    assert.matches('master.join(',result.sql.python,1,true)
    assert.matches('"full"',result.sql.python,1,true)
    assert.is_nil(result.sql.python:find('spark.sql(',1,true))
    for _,extension in ipairs{' group by id',''} do
      local multi=sql:gsub('as paid_sum from work.orders','as paid_sum from work.orders'..extension)
      if extension=='' then multi=multi:gsub('sum%(amount%) format=comma10.0 as paid_sum','amount as paid_sum') end
      local checked=compile(multi)
      diagnostic(checked,'SAS-MERGE-002','warning')
      assert.matches('SAS.assert_unique(',checked.sql.python,1,true)
    end
  end)

  it('uses the wider character BY length while rejecting incompatible key types',function()
    local src='data work.joined; merge a b; by id; run;'
    local function run(mode,right)
      return compile(src,{spark_fidelity=mode,observation_order={sorted_by={'id'},unique_by={'id'}},
        schema_provider={['work.a']={{name='id',type='character',length=2}},['work.b']={right}}})
    end
    local wide={name='id',type='character',length=8}
    local result=run('idiomatic',wide)
    assert.is_true(result.ok)
    diagnostic(result,'SEM-MERGE-KEY','warning')
    assert.equals(8,result.semantic.output_schema['work.joined'][1].length)
    diagnostic(run('strict',wide),'SEM-MERGE-KEY','error')
    diagnostic(run('idiomatic',{name='id',type='numeric'}),'SEM-MERGE-KEY','error')
  end)

  it('warns on missing DROP names only and still applies valid exclusions',function()
    local src='data work.x(drop=z); set orders(drop=amount absent); run;'
    local result=compile(src)
    assert.is_true(result.ok)
    assert.equals(2,#result.diagnostics)
    diagnostic(result,'SEM-PROJECTION','warning')
    assert.equals(1,#result.semantic.output_schema['work.x'])
    assert.equals('id',result.semantic.output_schema['work.x'][1].name)
    for _,mode in ipairs{'strict','idiomatic'} do
      local r=compile(src,{spark_fidelity=mode})
      assert.is_true(r.ok)
      diagnostic(r,'SEM-PROJECTION','warning')
      assert.matches('# WARNING SEM-PROJECTION',r.sql.python,1,true)
      assert.matches('unknown column absent',r.sql.python,1,true)
      assert.matches('unknown column z',r.sql.python,1,true)
    end
    for _,option in ipairs{'keep=z','rename=(z=k)','drop=id amount'} do
      diagnostic(compile('data x; set orders('..option..'); run;'),'SEM-PROJECTION','error')
    end
  end)
end)

describe('Shared PySpark schema',function()
  local columns=schema['work.orders']
  local function compile(program,options)
    options=options or {}
    options.dialect='pyspark'
    options.spark_schema='analytics'
    options.spark_fidelity=options.spark_fidelity or 'idiomatic'
    options.schema_provider=options.schema_provider or {['legacy.orders']=columns}
    return compiler.transpile(program,options)
  end

  local pipeline=[[
    data temp.orders; set sales.orders; output temp.orders; run;
    proc sql;
      create table reports.totals as select sum(amount) as total from work.orders;
    quit;
    data snapshot; set finance.totals; run;
  ]]

  it('shares permanent tables across librefs without colliding with WORK',function()
    for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
      local result=compile(pipeline,{spark_profile=profile})
      assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
      local tables=result.sql.output_manifest.tables
      assert.same({'work','orders'},tables[1].name_parts)
      assert.same({'analytics','totals'},tables[2].name_parts)
      assert.same({'work','snapshot'},tables[3].name_parts)
      local job=result.sql.python
      assert.matches('`analytics`.`orders`',job,1,true)
      for _,lib in ipairs{'sales','reports','finance','temp'} do
        assert.is_nil(job:find(lib..'%.'))
        assert.is_nil(job:find('`'..lib..'`',1,true))
      end
    end
  end)

  it('keeps TEMP and one-level outputs local with lazy WORK',function()
    local result=compile(pipeline,{spark_lazy_work=true})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local job=result.sql.python
    assert.matches('schema="analytics"',job,1,true)
    assert.matches('io.read("analytics.orders")',job,1,true)
    assert.matches('io.write(df_analytics_totals, "analytics.totals")',job,1,true)
    assert.matches('df_snapshot = df_analytics_totals',job,1,true)
    assert.matches('"orders": df_orders',job,1,true)
    assert.equals(1,select(2,job:gsub('io%.write%(','')))
  end)

  it('maps order and schema metadata without changing the original maps',function()
    local provider={['legacy.orders']=columns}
    local result=compile([[
      proc sort data=sales.orders; by id; run;
      data mart.x; set other.orders; by id; if first.id; run;
    ]],{schema_provider=provider,spark_fidelity='strict',
      observation_order={['legacy.orders']={unique_by={'id'}}},
      expected_schema={['reports.x']=columns}})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    assert.is_nil(provider['analytics.orders'])
    assert.is_table(result.semantic.output_schema['analytics.x'])
  end)

  it('retains macro members under a fixed destination schema',function()
    local result=compile([[
      %let lib=sales; %let src=orders; %let dest=copy;
      data out.&dest.; set &lib..&src.; run;
    ]],{retain_macros=true})
    assert.is_true(result.ok)
    assert.matches('"analytics." + sas_src',result.sql.python,1,true)
    assert.matches('"analytics." + sas_dest',result.sql.python,1,true)
  end)

  it('coalesces matching CSV descriptors for LIBNAME aliases in the same directory',function()
    local provider=require('sas2pyspark.schema_csv').parse([[libname,memname,name,type,length,varnum
S,Orders,id,numeric,8,1
STORE,Orders,id,numeric,8,1
]],'aliases.csv')
    local result=compile([[
      libname S "/path/s";
      libname store '/path/s/';
      data a; set s.orders; run;
      data b; set store.orders; run;
    ]],{schema_provider=provider,spark_lazy_work=true,
      observation_order={['s.orders']={unique_by={'id'}},['store.orders']={unique_by={'id'}}}})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    assert.equals(1,select(2,result.sql.python:gsub('io%.read%("analytics%.orders"%)','')))
    assert.is_nil(result.sql.python:find('/path/s',1,true))
    assert.is_table(provider['store.orders'])
    assert.is_nil(provider['analytics.orders'])
  end)

  it('resolves LIBNAME paths in the active compile-time macro scope',function()
    for _,declarations in ipairs{
      [[%let root=/path; %let dir=&root./s; libname s "&DIR."; libname store "/path/s";]],
      [[%let path="/path/s"; libname s &path.; libname store '/path/s/';]],
      [[%let root=/path; libname s "&root./s"; %let root=/other; libname store "/path/s";]],
      [[%macro bind(lib,dir);libname &lib. "&dir./s"; %mend;
        %bind(s,/path); %bind(store,/path);]],
      [[%let root=/path; libname s "&root./%scan(s t,1)"; libname store "/path/s";]]
    } do
      local r=compile(declarations..' data x; set s.orders; run; data y; set store.orders; run;',{
        spark_lazy_work=true,schema_provider={['s.orders']=columns,['store.orders']=columns}})
      assert.is_true(r.ok,declarations..' '..(r.diagnostics[1] and r.diagnostics[1].message or ''))
      assert.equals(1,select(2,r.sql.python:gsub('io%.read%("analytics%.orders"%)','')))
    end
  end)

  it('requires matching paths and metadata for aliases',function()
    local function collision(result)
      for _,d in ipairs(result.diagnostics) do
        if d.severity=='error' and d.code=='SEM-SCHEMA-COLLISION' then return d end
      end
      error('Expected a schema collision diagnostic')
    end
    for _,declarations in ipairs{
      '', 'libname s "/a"; libname store "/A";',
      'libname s "/a"; libname store "/a"; libname s clear;',
      'libname s "/a"; libname s "/b"; libname store "/b";',
      'libname s "/a"; /* libname store "/a"; */',
      'libname s "&dir."; libname store "&dir.";',
      [[proc sql noprint; select 10 into :dir; quit;
        libname s "/a/&dir."; libname store "/a/&dir.";]],
      [[%let dir=/a; libname s '&dir.'; libname store "/a";]],
      [[%let dir=/a; libname s "&dir."; %let dir=/b; libname store "&dir.";]],
      [[%macro bind(lib,dir);libname &lib. "&dir."; %mend;
        %bind(s,/a); %bind(store,/b);]],
      '%macro unused(); libname store "/a"; %mend; libname s "/a";'
    } do
      local r=compile(declarations..' data x; set s.orders; run;',{
        schema_provider={['s.orders']=columns,['store.orders']=columns}})
      assert.is_false(r.ok,declarations)
      collision(r)
    end
    local r=compile('libname s "/a"; libname store "/a"; data x; set s.orders; run;',{
      schema_provider={['s.orders']={{name='id',type='character',length=10}},
        ['store.orders']={{name='id',type='character',length=12}}}})
    assert.is_false(r.ok)
    assert.matches('conflicting metadata',collision(r).message)
  end)

  it('rejects overwrites and conflicting metadata after mapping',function()
    for _,src in ipairs{
      'data dst.orders; set sales.orders; run;',
      'data a.x; set sales.orders; run; data b.x; set sales.orders; run;',
      'proc sql; create table a.orders as select * from b.orders; quit;'
    } do
      local result=compile(src)
      assert.is_false(result.ok)
      assert.equals('SEM-OVERWRITE',result.diagnostics[1].code)
    end
    local result=compile('data x; set a.orders; run;',{
      schema_provider={['a.orders']=columns,['b.orders']={{name='other',type='numeric'}}}})
    assert.is_false(result.ok)
    assert.equals('SEM-SCHEMA-COLLISION',result.diagnostics[1].code)
  end)

  it('requires a single permanent schema identifier',function()
    for _,name in ipairs{'work','TEMP','','x.y','a;drop'} do
      assert.has_error(function() compiler.new({dialect='pyspark',spark_schema=name}) end)
    end
  end)
end)

describe('Idiomatic INPUT and PUT conversions',function()
  local function convert(body,opts)
    opts=opts or {}
    opts.dialect='pyspark'
    opts.spark_fidelity=opts.spark_fidelity or 'idiomatic'
    opts.schema_provider=opts.schema_provider or {['data.order']={
      {name='ID',type='character',length=15,format='$15.',informat='$15.',label='Order ID'},
      {name='AMOUNT',type='numeric'},{name='STATE',type='character',length=2}}}
    return compiler.transpile('data work.order; set data.order; '..body..' run;',opts)
  end

  it('converts INPUT back to the original character width',function()
    local r=convert('ID = INPUT(ID,8.);',{spark_native_inputs=true,spark_lazy_work=true,
      spark_code_style='clean',spark_rounding='idiomatic',spark_arithmetic='idiomatic'})
    assert.is_true(r.ok)
    local job=r.sql.python
    assert.matches('df_order = df_data_order.withColumn("ID", SAS.put(SAS.input(F.col("ID"), "8."), "BEST15."))',job,1,true)
    assert.matches('SAS.declared_input, ["ID", "AMOUNT", "STATE"]',job,1,true)
    for _,text in ipairs{'.select','F.col("AMOUNT")','F.col("STATE")','F.expr','.cast('} do
      assert.is_nil(job:find(text,1,true),text)
    end
    local out=r.semantic.output_schema['work.order']
    assert.equals('SEM-IMPLICIT-CONVERSION',r.diagnostics[1].code)
    assert.same({name='ID',type='character',length=15,format='$15.',informat='$15.',varnum=1,label='Order ID'},out[1])
    assert.equals('AMOUNT',out[2].name)
    assert.equals('STATE',out[3].name)
  end)

  it('converts PUT back to the original numeric type',function()
    local r=convert('ID = PUT(ID,8.);',{spark_lazy_work=true,spark_native_inputs=true,
      schema_provider={['data.order']={
        {name='ID',type='numeric',length=8,format='BEST12.',label='Order ID'},
        {name='AMOUNT',type='numeric'},{name='STATE',type='character',length=2}}}})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local job=r.sql.python
    assert.matches('df_order = df_data_order.withColumn("ID", SAS.input(SAS.put(F.col("ID"), "8."), "BEST32."))',job,1,true)
    assert.matches('SAS.declared_input, ["ID", "AMOUNT", "STATE"]',job,1,true)
    for _,text in ipairs{'.select','F.col("AMOUNT")','F.col("STATE")','F.expr','.cast('} do
      assert.is_nil(job:find(text,1,true),text)
    end
    local out=r.semantic.output_schema['work.order']
    assert.equals('SEM-IMPLICIT-CONVERSION',r.diagnostics[1].code)
    assert.same({name='ID',type='numeric',length=8,format='BEST12.',varnum=1,label='Order ID'},out[1])
    assert.equals('AMOUNT',out[2].name)
    assert.equals('STATE',out[3].name)
  end)

  it('keeps earlier and later reads in the original type',function()
    for kind,body in pairs({
      numeric='before=amount; amount=put(amount,z8.); after=amount+1;',
      character='before=ID; ID=input(ID,8.); after=strip(ID);'
    }) do
      local r=convert(body)
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      local out=r.semantic.output_schema['work.order']
      assert.equals(kind,out[4].type)
      assert.equals(kind,out[5].type)
    end
  end)

  it('uses the same helper for new columns and retains explicit subsets',function()
    local r=convert('parsed=input(ID,anydtdte15.); keep ID parsed;',{
      datestyle='DMY',yearcutoff=1950})
    assert.is_true(r.ok)
    assert.matches('.select(',r.sql.python,1,true)
    assert.matches('SAS.input(F.col("ID"), "ANYDTDTE15.", datestyle="DMY", yearcutoff=1950)',r.sql.python,1,true)
    assert.equals(2,#r.semantic.output_schema['work.order'])
  end)

  it('keeps strict typing and rejects ambiguous type changes',function()
    assert.is_false(convert('ID=input(ID,8.);',{spark_fidelity='strict'}).ok)
    assert.is_false(convert('amount=put(amount,8.);',{spark_fidelity='strict'}).ok)
    for _,body in ipairs{'if amount then amount=put(amount,8.);','amount=put(amount,99.);',
        'if amount then ID=input(ID,8.);','ID=42;','ID=input(STATE,8.);','ID=input(ID,99.);'} do
      assert.is_false(convert(body).ok,body)
    end
  end)
end)

describe('Idiomatic DATA step conditions',function()
  local first=[[
    if upcase(STATUS) not in ("CANCELLED", "FAILED") then CHECKOUT_FLAG="COMPLETE";
    else CHECKOUT_FLAG="NOT COMPLETE";
  ]]
  local second=[[
    if PAYMENT_STATUS ne "FAILED" or upcase(STATUS) in ("PASS", "COMPLETE") then CHECKOUT_FLAG="COMPLETE";
    else CHECKOUT_FLAG="NOT COMPLETE";
  ]]
  local function compile(body)
    local result=compiler.transpile('data WORK.ORDERS; set DATA.ORDERS; format CHECKOUT_FLAG $100.; '..body..' run;',{
      dialect='pyspark',spark_lazy_work=true,spark_fidelity='idiomatic',
      schema_provider={['data.orders']={
        {name='STATUS',type='character',length=20},{name='PAYMENT_STATUS',type='character',length=20},
        {name='ID',type='numeric'}}}})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local job=result.sql.python
    for _,fragment in ipairs{'F.expr(', 'CASE WHEN', '.select', 'spark.sql(', 'NOT COMP"', string.rep(' ',80)} do
      assert.is_nil(job:find(fragment,1,true),fragment)
    end
    return job,result.semantic.output_schema['work.orders']
  end

  it('uses the last unconditional IF/ELSE and preserves the full formatted result',function()
    local job,out=compile(first..second)
    assert.is_nil(job:find('CANCELLED',1,true))
    assert.matches('~SAS.text_eq(F.col("PAYMENT_STATUS"), "FAILED")',job,1,true)
    assert.matches('| SAS.trimn(SAS.upcase(F.col("STATUS"))).isin("PASS", "COMPLETE")',job,1,true)
    assert.matches('F.when(',job,1,true)
    assert.matches('.otherwise("NOT COMPLETE")',job,1,true)
    assert.matches('SAS.char_pad(',job,1,true)
    assert.matches('.withColumn("CHECKOUT_FLAG", col_checkout_flag)',job,1,true)
    assert.equals(100,out[4].length)
    assert.equals('$100.',out[4].format)
  end)

  it('emits negated membership when the first assignment is observed',function()
    local job=compile(first..' original=CHECKOUT_FLAG; '..second)
    assert.matches('~SAS.trimn(SAS.upcase(F.col("STATUS"))).isin("CANCELLED", "FAILED")',job,1,true)
    assert.matches('.isin("PASS", "COMPLETE")',job,1,true)
    assert.matches('.withColumns({',job,1,true)
  end)

  it('handles trailing blanks, numeric lists, and nested functions',function()
    local job=compile([[
      if lowcase(strip(STATUS)) in ("pass  ", "done") and ID not in (1,2)
        then CHECKOUT_FLAG="OK"; else CHECKOUT_FLAG="REVIEW";
    ]])
    assert.matches('SAS.lowcase(SAS.strip(F.col("STATUS")))',job,1,true)
    assert.matches('.isin("pass", "done")',job,1,true)
    assert.matches('~F.coalesce(',job,1,true)
    assert.matches('.isin(1.0, 2.0)',job,1,true)
  end)
end)

describe('Idiomatic conditional conversion chains',function()
  local function job(source)
    local result=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,
      schema_provider={['work.raw']={{name='id',type='numeric'},
        {name='code',type='character',length=12},{name='status',type='character',length=8}}}})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local python=result.sql.python
    for _,fragment in ipairs{'col_if_condition','spark.sql(', 'F.expr(', '.selectExpr(', 'CASE WHEN'} do
      assert.is_nil(python:find(fragment,1,true),python)
    end
    return python
  end

  it('keeps the original column when an ELSE IF chain has no final ELSE',function()
    local python=job([[
      data parsed; set raw;
        if status='A' then id=input(code,8.);
        else if status='B' then id=input(code,comma12.);
        else if id>0 then id=id+1;
      run;]])
    assert.matches('.otherwise(F.col("id"))',python,1,true)
    assert.matches('SAS.input(F.col("code"), "COMMA12.")',python,1,true)
    assert.equals(3,select(2,python:gsub('%.when%(','')))
    assert.is_nil(python:find('col_id_2',1,true))
  end)

  it('reads the entry value when earlier assignments did not run',function()
    local python=job([[
      data parsed; set raw;
        if status='A' then id=input(code,8.);
        else if id>10 then id=id+1;
        else id=id-1;
      run;]])
    assert.matches('F.col("id") > F.lit(10.0)',python,1,true)
    assert.matches('.otherwise(SAS.finite(F.col("id") - F.lit(1.0)))',python,1,true)
    assert.equals(1,select(2,python:gsub('F%.when%(','')))
  end)

  it('uses the current DO branch value for a dependent PUT',function()
    local python=job([[
      data parsed; set raw;
        if status='A' then do; n=input(code,8.); flag=put(n,z8.); end;
        else if status='B' then do; n=0; flag=put(n,z8.); end;
        else do; n=id; flag=put(n,8.); end;
      run;]])
    assert.matches('SAS.put(SAS.input(F.col("code"), "8."), "Z8.")',python,1,true)
    assert.matches('.withColumns({',python,1,true)
    assert.equals(2,select(2,python:gsub('F%.when%(','')))
    assert.is_nil(python:find('col_n_2',1,true))
  end)

  it('fits numeric PUT results to a wider flag without expanding the input expression',function()
    local python=job([[
      data parsed; set raw;
        format flag $100.;
        if input(code,8.)>100 then flag=put(id,z8.);
        else if status='A' then flag=put(input(code,comma8.),8.);
        else flag='OTHER';
      run;]])
    assert.matches('F.rpad(SAS.put(SAS.input(F.col("code"), "COMMA8."), "8."), 100, " ")',python,1,true)
    assert.matches('.otherwise("OTHER".ljust(100))',python,1,true)
    assert.is_nil(python:find('SAS.char_pad',1,true))
  end)

  it('flattens SQL ELSE CASE with conversions in predicates and results',function()
    local python=job([[
      proc sql;
        create table parsed as
        select *, case when input(code,8.)>100 then put(id,z8.)
          else case upcase(status)
            when 'A' then put(input(code,8.),8.)
            when 'B' then 'B' else 'OTHER'
          end
        end as flag from raw;
      quit;]])
    assert.matches('SAS.input(F.col("code"), "8.") >',python,1,true)
    assert.matches('SAS.put(SAS.input(F.col("code"), "8."), "8.")',python,1,true)
    assert.matches('.otherwise("OTHER")',python,1,true)
    assert.equals(1,select(2,python:gsub('F%.when%(','')))
    assert.equals(3,select(2,python:gsub('%.when%(','')))
    assert.is_nil(python:find('.withColumn(',1,true))
  end)
end)

describe('Idiomatic multi-input SET',function()
  local source='data work.append; set order.north order.south order.east order.west; run;'
  local id={name='ID',type='numeric'}
  local name={name='NAME',type='character',length=5}
  local schemas={
    ['order.north']={id,name},
    ['order.south']={id,{name='NAME',type='character',length=12},
                     {name='START',type='numeric',format='DATE9.'}},
    ['order.east']={id},
    ['order.west']={id,{name='DT',type='numeric',semantic_kind='datetime'}},
  }
  local function job(opts)
    opts.dialect='pyspark'
    opts.spark_fidelity=opts.spark_fidelity or 'idiomatic'
    opts.schema_provider=schemas
    local r=compiler.transpile(source,opts)
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    return r.sql.python
  end

  it('groups the schema once and delegates width adjustments to the runtime',function()
    for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
      local code=job{spark_profile=profile}
      assert.equals(1,select(2,code:gsub('SAS%.align_column_schema%(','')))
      for _,arg in ipairs{'character={"NAME": 5}', 'numeric=["ID"]', 'dates=["START"]',
                          'datetimes=["DT"]', 'resize={1: ["NAME"]}'} do
        assert.matches(arg,code,1,true)
      end
      for _,unneeded in ipairs{'.cast(','.selectExpr(','.unionByName(','.select('} do
        assert.is_nil(code:find(unneeded,1,true))
      end
    end
  end)

  it('uses lazy input frames and respects explicit projection mode',function()
    local code=job{spark_lazy_work=true}
    assert.matches('[df_order_north, df_order_south, df_order_east, df_order_west]',code,1,true)
    for _,opts in ipairs{{spark_native_inputs=false},{spark_fidelity='strict'}} do
      assert.is_nil(job(opts):find('SAS.align_column_schema(',1,true))
    end
  end)
end)

describe('Idiomatic PROC SQL UNION ALL',function()
  local sql=[[
    proc sql;
      create table work.append as
        select * from orders union all select * from orders
        union all select * from orders union all select * from orders;
    quit;]]

  it('uses one positional alignment without projecting every input or output',function()
    for _,profile in ipairs{'generic','minio-delta','minio-hive'} do
      local job=generate(sql,'idiomatic',{spark_profile=profile})
      assert.equals(1,select(2,job:gsub('SAS%.align_column_schema%(','')))
      assert.matches('positional=True',job,1,true)
      assert.matches('numeric=["id", "amount"]',job,1,true)
      for _,unneeded in ipairs{'spark.sql(','.cast(','.select(','.unionByName('} do
        assert.is_nil(job:find(unneeded,1,true))
      end
    end
  end)

  it('retains branch expressions and the first SELECT names in lazy queries',function()
    local job=generate([[
      proc sql;
        select id as first_id, amount from orders
        union all select amount, id+1 as next_id from orders where id>1;
      quit;]],'idiomatic',{spark_lazy_work=true})
    assert.matches('queries.append(SAS.align_column_schema(',job,1,true)
    assert.matches('numeric=["first_id", "amount"]',job,1,true)
    assert.matches('.filter(',job,1,true)
    assert.matches('.alias("next_id")',job,1,true)
  end)

  it('preserves distinct boundaries and projects explicit columns on native opt-out',function()
    local mixed=generate((sql:gsub('union all','union',1)),'idiomatic')
    assert.matches('.distinct()',mixed,1,true)
    assert.is_nil(mixed:find('spark.sql(',1,true))
    assert.is_nil(generate(sql,'strict'):find('SAS.align_column_schema(',1,true))
    local projected=generate(sql,'idiomatic',{spark_native_inputs=false})
    assert.matches('SAS.align_column_schema(',projected,1,true)
    assert.matches('.select(',projected,1,true)
    assert.is_nil(projected:find('spark.sql(',1,true))
  end)
end)

describe('Idiomatic observation order and control flow',function()
  local inputs={
    ['work.orders']={{name='id',type='numeric'},{name='amount',type='numeric'},
      {name='code',type='character',length=5}},
    ['work.lookup']={{name='code',type='character',length=5},{name='label',type='character',length=12}},
  }
  local function build(source,opts)
    opts=opts or {}
    opts.dialect='pyspark'
    opts.schema_provider=inputs
    opts.spark_fidelity=opts.spark_fidelity or 'idiomatic'
    return compiler.transpile(source,opts)
  end
  local function success(result)
    local errors={}
    for _,d in ipairs(result.diagnostics) do errors[#errors+1]=d.code..' '..d.message end
    assert.is_true(result.ok,table.concat(errors,'\n'))
    return result.sql.python
  end
  local function has(result,code)
    for _,d in ipairs(result.diagnostics) do if d.code==code then return d end end
  end
  local dedup='proc sort data=orders out=kept nodupkey dupout=removed; by id; run;'
  local inline_orders=[[
data orders;
  input amount id;
datalines;
5012 201
5001 202
5003 201
;
run;
]]
  it('uses the private DATALINES ordinal for both NODUPKEY and DUPOUT',function()
    local result=build(inline_orders..dedup,{spark_lazy_work=true,standalone=true,fail_on_incomplete=true})
    local code=success(result)
    assert.is_true(result.sql.requires_python)
    for _,table in ipairs(result.sql.output_manifest.tables) do
      assert.equals(2,#table.columns)
    end
    assert.is_nil(has(result,'SEM-SORT-TIES'))
    assert.is_nil(code:find('SAS-ORDER-001',1,true))
    assert.matches('(5012.0, 201.0, 1.0)',code,1,true)
    assert.matches('(5003.0, 201.0, 3.0)',code,1,true)
    assert.matches('df_orders = _ordered_df_orders.drop("__sas_inline_order")',code,1,true)
    assert.matches('F.col("`__sas_inline_order`").asc_nulls_first()',code,1,true)
    assert.matches('ranked_rows = _ordered_df_orders.withColumn(',code,1,true)
    assert.equals(2,select(2,code:gsub('%.drop%("__sas_sort_window", "__sas_inline_order"%)','')))
    assert.is_nil(code:find('sas_runtime',1,true))
  end)
  it('keeps the private order out of ordinary frames and respects supplied order',function()
    local plain=success(build(inline_orders,{spark_lazy_work=true}))
    assert.is_nil(plain:find('__sas_inline_order',1,true))
    local code=success(build(inline_orders..dedup,{spark_lazy_work=true,
      observation_order={['work.orders']={key='amount',stable=true,unique=true,source='metadata'}}}))
    assert.matches('F.col("`amount`").asc_nulls_first()',code,1,true)
    assert.is_nil(code:find('__sas_inline_order',1,true))
  end)
  it('passes a collision-free private order through named WORK transformations',function()
    local rows=inline_orders:gsub('input amount','input __sas_inline_order')
    local code=success(build(rows..dedup..[[
      data x; set orders; run;
      data y; set kept; run;
    ]],{spark_lazy_work=true,spark_step_functions=true}))
    assert.matches('df_orders, _ordered_df_orders = build_orders(spark)',code,1,true)
    assert.matches('df_kept, df_removed = build_kept_and_removed(_ordered_df_orders)',code,1,true)
    assert.matches('F.col("`__sas_inline_order_`").asc_nulls_first()',code,1,true)
    assert.matches('df_orders = _ordered_df_orders.drop("__sas_inline_order_")',code,1,true)
  end)
  it('warns without a sequence and shares the ranking across DUPOUT projections',function()
    local result=build(dedup,{spark_lazy_work=true})
    local code=success(result)
    assert.equals('warning',has(result,'SEM-SORT-TIES').severity)
    assert.equals(1,select(2,code:gsub('SAS%-ORDER%-001','')))
    assert.matches('Review the shared DUPOUT ranking',code,1,true)
    assert.equals(1,select(2,code:gsub('F.row_number%(','')))
    assert.matches('df_kept = ranked_rows.filter(',code,1,true)
    assert.matches('df_removed = ranked_rows.filter(',code,1,true)
    assert.matches('F.col("`amount`")',code,1,true)
    assert.is_nil(code:find('selectExpr',1,true))
    local ordered=build(dedup,{observation_order={['work.orders']={
      key='amount',stable=true,unique=true,source='metadata'}}})
    assert.matches('F.row_number()',success(ordered),1,true)
    assert.is_nil(has(ordered,'SEM-SORT-TIES'))
    assert.is_nil(success(ordered):find('SAS-ORDER-001',1,true))
    assert.is_truthy(has(build(dedup,{spark_fidelity='strict'}),'SEM-ORDER-REQUIRED'))
    for _,option in ipairs{'nodup','noduprecs'} do
      local src='proc sort data=orders out=kept '..option..';by id;run;'
      local result=build(src)
      assert.matches('SAS-ORDER-002',success(result),1,true)
      assert.matches('F.lag(record)',success(result),1,true)
      assert.equals('warning',has(result,'SEM-SORT-TIES').severity)
      assert.is_truthy(has(build(src,{spark_fidelity='strict'}),'SEM-ORDER-REQUIRED'))
    end
  end)
  it('marks only unordered NODUPKEY steps with their source and all BY keys',function()
    local source='proc sort data=orders out=a;by id;run;\nproc sort data=orders out=b nodupkey;by id code;run;'
    for _,opts in ipairs{{spark_lazy_work=true},{spark_write_order='preserve'}} do
      local code=success(build(source,opts))
      assert.equals(1,select(2,code:gsub('SAS%-ORDER%-001','')))
      assert.matches('# Source       Line 2',code,1,true)
      assert.matches('# Operation    PROC SORT NODUPKEY',code,1,true)
      assert.matches('# Dataset      orders',code,1,true)
      assert.matches('# Key          id, code',code,1,true)
    end
  end)
  it('uses dropDuplicates and normalizes SAS character keys without changing the output',function()
    local code=success(build([[
      proc sort data=orders out=a(keep=id) nodupkey;by id;run;
      proc sort data=lookup out=b nodupkey;by code;run;
    ]]))
    assert.matches('.dropDuplicates(["id"])',code,1,true)
    assert.matches('F.rtrim(F.coalesce(',code,1,true)
    assert.matches('.dropDuplicates(["__sas_sort_window_"]).drop(',code,1,true)
  end)
  it('handles conditional deletion without relaxing strict mode',function()
    local source='data customers; set orders; if missing(id) then delete; run;'
    assert.matches('.filter(',success(build(source)),1,true)
    assert.is_truthy(has(build(source,{spark_fidelity='strict'}),'SEM-DATA-UNSUPPORTED'))
    success(build('data a;set orders;if id>0 then do; if amount<0 then delete; end;else delete;run;'))
  end)

  local schedule=[[
    data schedule(keep=id term closing interest);
      set prepared;
      closing=amount;
      do term=1 to 3;
        interest=closing*0.05;
        closing=closing+interest;
        output;
      end;
    run;
    data totals(keep=id total maturity);
      set schedule;
      by id;
      if first.id then total=0;
      total+interest;
      if last.id then do;
        maturity=closing;
        output;
      end;
    run;
  ]]
  local prepare=[[
    proc sort data=lookup out=codes nodupkey; by code; run;
    proc sort data=orders out=dedup nodupkey; by id; run;
    proc sort data=dedup out=by_code; by code; run;
    data stage rejected;
      merge by_code(in=a) codes(in=b);
      by code;
      if a;
      if b then output stage; else output rejected;
    run;
    proc sql;
      create table enriched as select s.id,s.amount,c.label from stage as s
      left join codes as c on s.code=c.code order by s.id;
    quit;
    data prepared;set enriched;run;
  ]]
  it('tracks unique keys through a left MERGE, SQL lookup and counted output',function()
    local code=success(build(prepare..schedule,{spark_lazy_work=true}))
    assert.matches('df_schedule.groupBy(F.col("id")).agg(',code,1,true)
    assert.matches('F.coalesce(F.sum(F.col("interest")), F.lit(0.0))',code,1,true)
    assert.matches('F.max_by(F.col("closing"), F.col("term"))',code,1,true)
    local other=success(build(prepare..schedule:gsub('total=0','total=10')))
    assert.is_nil(other:find('F.max_by(',1,true))
  end)
  it('does not infer a total order from repeated emit sites or an unverified join',function()
    for _,source in ipairs{
      prepare..schedule:gsub('output;','output;output;'),
      prepare:gsub('join codes','join lookup')..schedule,
      prepare:gsub('order by s.id','order by s.amount')..schedule,
    } do
      assert.is_truthy(has(build(source),'SEM-BY-SORT'))
    end
  end)
  it('reports the failed producer instead of cascading missing WORK schema errors',function()
    local result=build([[
      data broken; set orders; z=unknown_column; run;
      proc sort data=broken out=kept nodupkey dupout=removed; by id;run;
      proc sql;create table q as select * from removed;quit;
      data final;set q;run;
    ]])
    assert.is_false(result.ok)
    local n=0
    for _,d in ipairs(result.diagnostics) do
      if d.code=='SEM-BLOCKED' then
        n=n+1
        assert.equals('info',d.severity)
        assert.matches('failed step at line 1',d.message,1,true)
      end
    end
    assert.equals(3,n)
    assert.is_nil(has(result,'SEM-INPUT-SCHEMA'))
    assert.is_nil(has(result,'SEM-UNKNOWN-SCHEMA'))
  end)
  local checkout=[[
    data work.orders;
      set work.orders;
      format ym yymmn6.;
      if missing(amount) or amount='' then do;
        ym='';
      end;
      else do;
        ym=mdy(month(amount),15,year(amount));
      end;
    run;
  ]]
  it('diagnoses unmatched ELSE and keeps distinct variable spellings separate',function()
    local malformed=build(checkout:gsub('end;%s+else','else'),{spark_lazy_work=true})
    assert.is_false(malformed.ok)
    assert.matches('missing END;',has(malformed,'PAR-301').message,1,true)
    local separate=checkout:gsub("ym=''","ym_blank=''"):gsub("ym=mdy","ym_value=mdy")
    local result=build(separate,{spark_lazy_work=true})
    success(result)
    assert.is_truthy(has(result,'SAS-UNINITIALIZED'))
    local columns=result.sql.output_manifest.tables[1].columns
    assert.same({'ym','ym_blank','ym_value'},{columns[4].name,columns[5].name,columns[6].name})
  end)
  it('uses the numeric descriptor before fitting a blank first branch',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local result=build(checkout:gsub('data work.orders','data copy'),{spark_fidelity=mode})
      success(result)
      local field=result.sql.output_manifest.tables[1].columns[4].sas
      assert.equals('numeric',field.type)
      assert.equals('yymmn6.',field.format:lower())
      assert.equals('date',field.temporal.kind)
      local informat=build([[data copy; set orders; informat ym yymmdd10.;
        if ''=amount then ym=' '; else ym=amount; run;]],{spark_fidelity=mode})
      success(informat)
      assert.equals('numeric',informat.sql.output_manifest.tables[1].columns[4].sas.type)
    end
    local text=build([[data copy; set orders; format ym $6.;
      if missing(amount) then ym=''; else ym='202601'; run;]])
    success(text)
    assert.equals('character',text.sql.output_manifest.tables[1].columns[4].sas.type)
    local source=checkout:gsub('data work.orders','data copy')
    local inferred=build((source:gsub('format ym yymmn6%.;','')))
    success(inferred)
    assert.is_truthy(has(inferred,'SAS-TYPE-INFERENCE'))
    assert.equals('date',inferred.sql.output_manifest.tables[1].columns[4].sas.temporal.kind)
    assert.is_truthy(has(build((source:gsub("ym=''","ym='bad'"))),'SEM-ASSIGN'))
  end)
  it('rebinds WORK from the previous version and limits Delta schema additions to in-place WORK',function()
    local lazy=build(checkout..'data orders; set work.orders; label_ym=put(ym,yymmn6.); run;',
      {spark_lazy_work=true})
    local code=success(lazy)
    assert.is_true(lazy.sql.requires_python)
    assert.equals(1,select(2,code:gsub('io%.read%("orders"%)','')))
    assert.equals(1,select(2,code:gsub('F%.col%("__sas_date_1"%)%.isNull%(%)','')))
    assert.is_nil(code:find('io.write(',1,true))
    for _,mode in ipairs{'strict','idiomatic'} do
      local opts={spark_profile='minio-delta',spark_fidelity=mode}
      local persistent=success(build(checkout,opts))
      assert.is_truthy(persistent:find('allow_work_additions=True',1,true))
      local copy=success(build(checkout:gsub('data work.orders','data copy'),opts))
      assert.is_nil(copy:find('allow_work_additions',1,true))
    end
    assert.is_truthy(has(build(checkout),'SEM-OVERWRITE'))
    local raw=success(build(checkout,{spark_profile='minio-delta',spark_code_style='raw',spark_fidelity='strict'}))
    assert.is_truthy(raw:find('allow_work_additions=True',1,true))
    assert.is_truthy(has(build('data orders; set work.orders; run;',{spark_profile='minio-delta'}),'SEM-OVERWRITE'))
    local dynamic='%let member=orders; data work.&member.; set work.&member.; run;'
    assert.is_truthy(has(build(dynamic,{spark_lazy_work=true,retain_macros=true}),'SEM-OVERWRITE'))
    for _,opts in ipairs{{spark_lazy_work=true},{spark_profile='minio-delta'}} do
      assert.is_truthy(has(build('data mart.x; set mart.x; run;',opts),'SEM-OVERWRITE'))
      assert.is_truthy(has(build('data orders copy; set orders; run;',opts),'SEM-OVERWRITE'))
    end
  end)
  it('publishes only the final permanent schema across MERGE, SET and a logical sort',function()
    local result=build([[
      data mart.detail; set orders; run;
      data snapshot; set mart.detail; run;
      data mart.detail;
        merge mart.detail(in=a) lookup(in=b);
        by code;
        if a;
        if not b then do; label='unknown'; end;
      run;
      data mart.detail; set mart.detail; paid=coalesce(amount,0); run;
      proc sort data=mart.detail; by descending paid id; run;
      data mart.detail; set mart.detail; seq_no+1; run;
    ]],{spark_lazy_work=true,spark_native_inputs=true,standalone=true,fail_on_incomplete=true})
    local code=success(result)
    assert.equals(1,select(2,code:gsub('io%.write%(','')))
    assert.matches('io.write(df_mart_detail, "mart.detail")',code,assert(code:find('seq_no',1,true)),true)
    assert.is_nil(code:find('io.read("mart.detail")',1,true))
    assert.is_nil(code:find('import sas_runtime',1,true))
    local manifest=result.sql.output_manifest.tables
    assert.equals(2,#manifest)
    assert.equals('seq_no',manifest[1].columns[6].name)
    assert.equals(3,#manifest[2].columns)
  end)
  it('keeps in-place updates scoped to fixed, single-output DATA steps within a lazy job',function()
    local create='data mart.detail; set orders; run; '
    local update='data mart.detail; set mart.detail; amount=0; run;'
    local schema={['mart.detail']=inputs['work.orders'],['work.orders']=inputs['work.orders'],
      ['work.lookup']=inputs['work.lookup']}
    assert.is_truthy(has(build(create..update,{spark_profile='minio-delta'}),'SEM-OVERWRITE'))
    for _,source in ipairs{
      create..'data mart.detail backup; set mart.detail; run;',
      create..'data mart.detail; set mart.detail orders; run;',
      create..'data mart.detail; set orders; run;',
      '%let member=detail; data mart.&member.; set orders; run; '..update,
      create..'%let member=detail; data mart.&member.; set mart.&member.; run;',
      'proc sort data=mart.detail; by id; run; '..update,
      'data mart.detail; merge mart.detail lookup; by code; run;'
    } do
      local result=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,
        schema_provider=schema,retain_macros=true})
      assert.is_truthy(has(result,'SEM-OVERWRITE'),source)
    end
  end)
  it('requires order if a MERGE default can vary within the BY group',function()
    local start='data result; merge orders(in=a) lookup(in=b); by code; if a; '
    for _,guard in ipairs{'if amount>1 then', 'if not b then if amount>1 then'} do
      local result=build(start..guard.." do; label='changed'; end; run;",{spark_lazy_work=true})
      assert.is_truthy(has(result,'SEM-ORDER-REQUIRED'))
    end
  end)
  it('preserves YYMMN dates and supports formatted output in both modes',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local result=build([[
        data calendar_day;
          format year_month yymmn6.;
          year_month=mdy(01,15,2026);
        run;
        data calendar_text;
          set calendar_day;
          displayed=vvalue(year_month);
          explicit=put(year_month,yymmn6.);
        run;
      ]],{spark_fidelity=mode})
      success(result)
      for _,t in ipairs(result.sql.output_manifest.tables) do
        local column=t.columns[1].sas
        assert.equals('numeric',column.type)
        assert.equals('yymmn6.',column.format:lower())
        assert.equals('date',column.temporal.kind)
      end
      local display=build('data dated; set orders; format id yymmn6.; run;',{spark_fidelity=mode})
      success(display)
      assert.equals('date',display.sql.output_manifest.tables[1].columns[1].sas.temporal.kind)
    end
  end)
  it('supports additional calendar PUT formats in idiomatic compilation and preserves DATE9.',function()
    local source=[[
      proc sql;create table calendar as select
        put(id,date9.) as dt,put(id,yymmn6.) as ym,put(id,ddmmyyd10.) as eu,
        put(id,julian7.) as ordinal,put(id,year4.) as yr,
        input(code,b8601da8.) as iso from orders;quit;
    ]]
    local code=success(build(source))
    for _,fmt in ipairs{'DATE9.','YYMMN6.','DDMMYYD10.','JULIAN7.','YEAR4.','B8601DA8.'} do
      assert.matches('"'..fmt..'"',code,1,true)
    end
    assert.is_truthy(has(build(source,{spark_fidelity='strict'}),'FUNC-FORMAT'))
    success(build('data a;set orders;dt=put(id,date9.);run;',{spark_fidelity='strict'}))
  end)
end)

describe('Idiomatic DATA steps with multiple OUTPUT sites',function()
  local function job(source,options)
    local opts=options or {}
    opts.dialect='pyspark'
    opts.spark_lazy_work=true
    opts.spark_native_inputs=true
    opts.schema_provider={['work.raw']={
      {name='id',type='numeric'},{name='text',type='character',length=16},
      {name='first_day',type='numeric'},{name='last_day',type='numeric'}}}
    local result=compiler.transpile(source,opts)
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    return result.sql.python
  end

  it('matches OUTPUT destinations by name and filters on the shared validation result',function()
    local code=job([[
      data good(keep=id amount opened) bad(keep=id reason);
        length reason $20;
        set raw;
        amount=input(compress(text,'$,'),?? best12.);
        opened=input(strip(text),?? yymmdd10.);
        reason='';
        if missing(amount) then reason='Bad value';
        else if missing(opened) then reason='Bad date';
        if reason ne '' then output bad;
        else output good;
      run;
    ]])
    assert.is_nil(code:find('spark.sql(',1,true))
    assert.matches('SAS.input(SAS.compress(F.col("text"), "$,"), "BEST12.")',code,1,true)
    assert.matches('SAS.input(SAS.strip(F.col("text")), "YYMMDD10.")',code,1,true)
    assert.matches('.when(col_opened.isNull()',code,1,true)
    assert.matches('df_bad = shared.filter((~SAS.text_eq(F.col("reason"), "")))',code,1,true)
    assert.matches('df_good = shared.filter(SAS.text_eq(F.col("reason"), ""))',code,1,true)
    assert.is_nil(code:find('emit_1',1,true))
  end)

  it('retains snapshots across later assignments even with equal-width targets',function()
    local code=job([[
      data labels(keep=text) numbers(keep=id);
        set raw;
        if id>0 then output numbers;
        else do;
          text='invalid';
          output labels;
        end;
      run;
    ]])
    assert.is_nil(code:find('spark.sql(',1,true))
    assert.matches('df_numbers = shared.filter(F.col("emit_1")).select("id")',code,1,true)
    assert.matches('df_labels = shared.filter(F.col("emit_2")).select("text")',code,1,true)
    assert.is_nil(code:find('F.col("id").cast("string")',1,true))
  end)

  it('expands independent nested loops once per level and respects explicit fold',function()
    local source=[[
      data months(keep=start finish) days(keep=start d dow);
        set raw;
        if nmiss(first_day,last_day)=0;
        do offset=0 to intck('month',first_day,last_day);
          start=intnx('month',first_day,offset,'beginning');
          finish=intnx('month',start,0,'end');
          output months;
          do d=start to finish;
            dow=weekday(d);
            output days;
          end;
        end;
      run;
    ]]
    local code=job(source)
    assert.is_nil(code:find('spark.sql(',1,true))
    assert.equals(2,select(2,code:gsub('SAS%.do_sequence%(','')))
    assert.matches('df_months = rows.select("start", "finish")',code,1,true)
    assert.matches('df_days = rows.select("start", "d", "dow")',code,1,true)
    assert.is_nil(job(source,{spark_loop_strategy='fold'}):find('SAS.do_sequence(',1,true))
  end)

  it('uses a named PUT mapping and an explicit year alignment',function()
    local code=job([[
      proc format; value band 1-2='low' 3-5='high' other='other';run;
      data a;set raw;
        length band_text $8;
        band_text=put(id,band.);
        due=intnx('year',first_day,id,'sameday');
      run;
    ]])
    assert.matches('rules={(1, 2): "low", (3, 5): "high", ...: "other"}',code,1,true)
    assert.matches('SAS.intnx("year", F.col("first_day"), F.col("id"), "sameday")',code,1,true)
    assert.is_nil(code:find('F.expr(',1,true))
  end)
end)

describe('PROC SQL character widths on grouping keys',function()
  local function summary(fields,mode)
    local result=compiler.transpile('proc sql; create table work.summary as select '..fields..
      ' from work.deposits group by Region order by Region; quit;', {
      dialect='pyspark',spark_fidelity=mode or 'idiomatic',spark_write_order='preserve',
      schema_provider={['work.deposits']={{name='Region',type='character',length=16},
        {name='amount',type='numeric'}}}})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    return result.sql.python
  end

  it('formats the key after aggregation without projecting the whole result',function()
    local fields='Region length=10, count(*) as N, sum(amount) as total, mean(amount) as rate'
    local code=summary(fields)
    assert.is_nil(code:find('spark.sql(',1,true))
    assert.is_nil(code:find('.select(',1,true))
    assert.matches('.groupBy(F.rtrim(F.coalesce(F.col("Region"), F.lit(""))).alias("Region"))',code,1,true)
    assert.matches('F.count(F.lit(1)).cast("double").alias("N")',code,1,true)
    assert.matches('SAS.finite(F.sum(F.col("amount"))).alias("total")',code,1,true)
    assert.matches('SAS.finite(F.avg(F.col("amount"))).alias("rate")',code,1,true)
    local pad=assert(code:find('.withColumn("Region", SAS.char_pad(F.col("Region"), 10))',1,true))
    assert.is_true(code:find('.agg(',1,true)<pad and pad<code:find('.orderBy(',1,true))
    assert.matches('spark.sql(',summary(fields,'strict'),1,true)
  end)

  it('preserves SELECT order when a formatted key follows an aggregate',function()
    local code=summary('count(*) as N, Region length=10')
    assert.is_nil(code:find('spark.sql(',1,true))
    assert.matches('%.agg%(.+%.select%(.+F%.col%("N"%).+SAS%.char_pad%(F%.col%("Region"%), 10%)',code)
  end)
end)

describe('Idiomatic native sorts and SQL',function()
  local function compile(source,options)
    local opts=options or {}
    opts.dialect='pyspark'
    opts.spark_fidelity=opts.spark_fidelity or 'idiomatic'
    opts.schema_provider={orders={{name='id',type='numeric'},{name='amount',type='numeric'},
      {name='code',type='character',length=8}},lookup={{name='id',type='numeric'}}}
    return compiler.transpile(source,opts)
  end
  local function native(source,options)
    local result=compile(source,options)
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local code=result.sql.python
    assert.is_nil(code:find('spark.sql(',1,true),code)
    assert.is_nil(code:find('F.expr(',1,true),code)
    return code
  end

  it('normalizes text before DISTINCT even with a hidden sort column',function()
    local code=native('proc sql; create table dst as select distinct code from orders order by id; quit;',
      {spark_write_order='preserve'})
    local key=assert(code:find('"code": F.rtrim(F.coalesce(F.col("code"), F.lit("")))',1,true))
    assert.is_true(key<assert(code:find('Window.partitionBy',1,true)))
  end)

  it('keeps arithmetic overflow guards inside a larger expression',function()
    local code=native('data dst; set orders; ratio=(amount*id)/id; run;')
    assert.matches('SAS.finite(F.try_divide(SAS.finite(',code,1,true)
  end)

  it('sorts mixed keys before renaming and respects skipped final ordering',function()
    local src='proc sort data=orders out=dst(rename=(id=account));by descending id code;run;'
    local code=native(src,{spark_write_order='preserve'})
    assert.matches('.desc_nulls_last()',code,1,true)
    assert.matches('F.rtrim(F.coalesce(',code,1,true)
    assert.matches('.alias("account")',code,1,true)
    assert.is_nil(native(src):find('.orderBy(',1,true))
  end)

  it('uses verified order for a shared character-key split on Delta',function()
    local code=native('proc sort data=orders nodupkey dupout=bad;by code;run;',{
      spark_profile='minio-delta',observation_order={orders={
        key='id',stable=true,unique=true,source='metadata'}}})
    assert.matches('Window.partitionBy(F.rtrim(',code,1,true)
    assert.matches('F.col("`id`").asc_nulls_first()',code,1,true)
    assert.is_nil(code:find('SAS-ORDER-',1,true))
    local rejected=assert(code:find('"bad"',1,true))
    assert.is_truthy(code:find('"orders"',rejected,true))
  end)

  it('uses native summary functions and keeps MEDIAN with multiple arguments scalar',function()
    local code=native([[proc sql;select count(code) as c, count(distinct id) as n,
      avg(amount) as av, min(amount) as lo, max(amount) as hi, std(amount) as sd,
      var(amount) as v, median(amount) as med from orders;quit;]])
    for _,fn in ipairs{'rtrim','countDistinct','avg','min','max','stddev_samp','var_samp','median'} do
      assert.matches('F.'..fn..'(',code,1,true)
    end
    assert.matches('SAS.median(',native('proc sql;select median(id,amount) as x from orders;quit;'),1,true)
  end)

  it('compiles nested filters, groups, remerge and joined union arms across profiles',function()
    local src=[[
      proc sql;
        create table x as select a.id from
          (select id,sum(amount) as total from orders group by id having count(*)>1) a
          where a.id in (select id from lookup) and a.total between 1 and 3;
        create table y as select upcase(code) as c,count(*) as n from orders
          group by calculated c having calculated n>1;
        create table z as select id,amount,avg(amount) as av from orders
          group by id having amount>calculated av;
        create table u as select a.id from orders a inner join lookup b on a.id=b.id
          union select id from lookup union all select id from orders;
      quit;]]
    for _,opts in ipairs{{},{spark_lazy_work=true},{spark_profile='minio-delta'},{spark_profile='minio-hive'}} do
      local code=native(src,opts)
      for _,part in ipairs{'left_semi','.distinct()', '.over(Window.partitionBy(','.groupBy(','.filter('} do
        assert.matches(part,code,1,true)
      end
    end
  end)

  it('rejects invalid membership widths, correlation, and nested target reads',function()
    for _,source in ipairs{
      'select id from orders where id in (select id,amount from orders)',
      'select id from orders a where id in (select id from lookup where id=a.id)',
      'select id from (select id from dst) d',
      'select id from orders where amount > (select id from lookup)',
    } do
      assert.is_false(compile('proc sql; create table dst as '..source..';quit;').ok)
    end
  end)
end)

describe('Native DATA step expressions',function()
  local function native(program,extra)
    local opts=extra or {}
    opts.spark_lazy_work=true
    local code=generate(program,'idiomatic',opts)
    for _,sql in ipairs{'spark.sql(', 'F.expr(', '.selectExpr('} do
      assert.is_nil(code:find(sql,1,true),code)
    end
    return code
  end

  it('keeps sequence-only BY and unordered LAG explicit',function()
    local code=native('data flags; set orders; by id; f=first.id; l=last.id; run;',
      {observation_order={key='amount',source='metadata',stable=true,unique=true}})
    assert.matches('F.lag(F.struct(',code,1,true)
    assert.matches('F.lead(F.struct(',code,1,true)
    assert.matches('WARNING SAS-BY-001',code,1,true)
    local lag=native('data history; set orders; prev=lag(amount); run;')
    assert.matches('WARNING SAS-ORDER-003',lag,1,true)
    assert.matches('Window.orderBy(',lag,1,true)
    local strict=compiler.transpile('data history; set orders; prev=lag(amount); run;',
      {dialect='pyspark',schema_provider=schema,spark_fidelity='strict'})
    assert.is_false(strict.ok)
    assert.equals('SEM-ORDER-REQUIRED',strict.diagnostics[1].code)
  end)

  it('uses Column expressions for simple and computed splits and list PUT',function()
    local code=native([[
      data yes no; set orders; if amount>0 then output yes; else output no; run;
      data good bad; set orders; flag=(amount>0); if flag then output good; else output bad; run;
      data _null_; set orders; put 'order' id; run;
    ]])
    assert.matches('df_yes = shared.filter(',code,1,true)
    assert.matches('df_good = shared.filter(',code,1,true)
    assert.matches('queries.append(df)',code,1,true)
    assert.matches('WARNING SAS-PUT-001',code,1,true)
  end)

  it('uses sequence expansion and native state folds for counted DO',function()
    local code=native([[
      data simple; set orders; do i=1 to id; output; end; run;
      data snapshots; set orders; x=amount; do i=1 to id; x=x*2;output;end;run;
      data finalval; set orders; x=amount; do i=1 to id; x=x*2;end;run;
    ]])
    for _,name in ipairs{'SAS.do_sequence(', 'SAS.do_rows(', 'SAS.do_final('} do
      assert.matches(name,code,1,true)
    end
  end)
end)

describe('Idiomatic shared expressions and procedure outputs',function()
  local function job(source,options)
    options=options or {spark_lazy_work=true}
    local code=generate(source,'idiomatic',options)
    for _,sql in ipairs{'spark.sql(', 'F.expr(', '.selectExpr('} do
      assert.is_nil(code:find(sql,1,true),code)
    end
    return code
  end

  it('orders projected keys in displayed and persisted results without SQL',function()
    for _,target in ipairs{'','create table dst as '} do
      local code=job('proc sql; '..target..'select id from orders order by id desc;quit;',
        {spark_lazy_work=true,spark_native_inputs=true,spark_write_order='preserve'})
      assert.matches('.orderBy(',code,1,true)
      assert.matches('.desc_nulls_last()',code,1,true)
    end
  end)

  it('keeps distinct remerge statistics with calculated HAVING in DataFrames',function()
    for _,stat in ipairs{'nmiss','std','median','var','count'} do
      local code=job('proc sql; create table dst as select id,amount,'..stat..
        '(distinct amount) as stat from orders group by id having calculated stat>0;quit;')
      assert.matches('.filter(',code,1,true)
    end
  end)

  it('guards counted loops in THEN and ELSE groups and freezes branch selection',function()
    local program=[[
      data warranty; set orders;
        if id then do;
          id=0;
          do i=0 to intck('MONTH',amount,id);
            monthdays=day(intnx('month',amount,0,'end'));
          end;
        end;
        else do i=3 to 1 by -1;
          monthdays=i;
        end;
      run;]]
    local code=job(program)
    assert.equals(2,select(2,code:gsub('SAS%.do_fold%(','')))
    assert.matches('SAS.intck(',code,1,true)
    assert.matches('SAS.intnx(',code,1,true)
    local strict=generate(program,'strict')
    assert.matches('CASE WHEN',strict,1,true)
    assert.equals(2,select(2,strict:gsub('AGGREGATE%(','')))
  end)

  it('keeps guarded loop snapshots and a plain ELSE OUTPUT on a single DataFrame',function()
    local code=job([[
      data dst; set orders;
        if id then do i=1 to amount; output; end;
        else output;
      run;]],{spark_lazy_work=true,spark_loop_strategy='auto'})
    assert.matches('SAS.do_fold(',code,1,true)
    assert.matches('F.transform(',code,1,true)
    assert.equals(1,select(2,code:gsub('F%.explode%(','')))
  end)

  it('rejects reuse of an active index through a conditional nested loop',function()
    local result=compiler.transpile([[
      data dst;set orders;
        do i=1 to 2; if id then do i=1 to 2; x=i; end; end;
      run;]],{dialect='pyspark',schema_provider=schema,spark_fidelity='idiomatic'})
    assert.is_false(result.ok)
    assert.equals('SEM-DO-INDEX',result.diagnostics[1].code)
  end)

  it('combines nested counted loops with multiple snapshots and dynamic reads',function()
    local code=job([[
      data dst; set orders; array vals[2] id amount;
        do i=1 to 2; do j=1 to i;
          x=vals[i]; output; x=x+j; output;
        end; end;
      run;]])
    assert.matches('SAS.array_index(',code,1,true)
    assert.matches('SAS.do_fold(',code,1,true)
  end)

  it('binds trailing UNION sort expressions to the combined output',function()
    for _,native in ipairs{true,false} do
      for _,op in ipairs{'union','union all'} do
        local code=job('proc sql;select id as k from orders '..op..
          ' select amount from orders order by abs(k) desc,k+1;quit;',
          {spark_lazy_work=true,spark_native_inputs=native})
        local aligned=assert(code:find('positional=True',1,true))
        local sorted=assert(code:find('.orderBy(',1,true))
        assert.is_true(sorted>aligned)
        assert.equals(1,select(2,code:gsub('%.orderBy%(','')))
        assert.matches('.desc_nulls_last()',code,1,true)
      end
    end
  end)

  it('handles hidden ordering keys, DISTINCT and aggregate order expressions',function()
    local code=job([[
      proc sql;
        select distinct id as __sas_order_1 from orders order by amount;
        select id,sum(amount) as total from orders group by id order by sum(amount) desc;
        select id from orders group by id order by max(amount);
        create table dst as select id from orders order by abs(amount);
      quit;]],{spark_lazy_work=true,spark_write_order='preserve'})
    assert.matches('F.row_number()',code,1,true)
    assert.matches('__sas_order_1_',code,1,true)
    assert.matches('WARNING SAS-ORDER-003',code,1,true)
    assert.matches('F.col("total").desc_nulls_last()',code,1,true)
    assert.matches('F.max(',code,1,true)
    assert.matches('.drop(',code,1,true)
  end)

  it('uses native character sorting and byte-width PUT',function()
    local code=job([[
      data chars;set orders;a=put(id,best12.);b=put(amount,best12.);call sortc(of a b);run;
      data _null_;set chars;put a $varying8. id;run;]])
    assert.matches('F.sort_array(',code,1,true)
    assert.matches('F.get(',code,1,true)
    assert.matches('SAS.varying(',code,1,true)
  end)

  it('keeps typed SORT projections and shared DUPOUT without native inputs',function()
    local code=job([[
      proc sort data=orders out=dst(rename=(amount=amt)) nodupkey dupout=dups;
        by descending id;run;]],{spark_lazy_work=true,spark_native_inputs=false})
    assert.matches('Window.partitionBy(',code,1,true)
    assert.matches('.cast("double")',code,1,true)
    assert.matches('.alias("amt")',code,1,true)
    assert.matches('SAS-ORDER-001',code,1,true)
  end)

  it('shares word and calendar helpers between DATA assignments, joins and filters',function()
    local code=job([[
      data tagged;set orders; text=put(amount,best12.);
        token=scan(text,1,","); freq=countw(text,","); offset=find(text,"A","i");
        quarter=intnx("qtr",amount,1); weeks=intck("week",amount,id);run;
      proc sql;create table matches as
        select a.id, scan(a.text,1,",") as field, month(a.amount) as m
        from tagged a join tagged b on index(a.text,b.text)>0
        where countw(a.text,",")>0 and find(b.text,"x","i")=0;quit;
    ]])
    for _,part in ipairs{'SAS.scan(', 'SAS.countw(', 'SAS.find(', 'SAS.index(', 'SAS.month(',
        'SAS.intnx("qtr"', 'SAS.intck("week"'} do assert.matches(part,code,1,true) end
    assert.is_nil(code:find('SAS.register_sql(',1,true))
  end)

  it('normalizes only direct date inputs once using their physical names',function()
    for _,mode in ipairs{'idiomatic','strict'} do
      local code=generate([[
        data tagged;
          set orders(rename=(amount=order_date));
          format year_month yymmn6.;
          year_month=mdy(month(order_date),10,year(order_date));
        run;
      ]],mode)
      local input='spark.table("`orders`")'
      if mode=='idiomatic' then input=input..'.transform(SAS.declared_input, ["id", "amount"], "orders")' end
      assert.matches('_sas_date_inputs('..input..', "amount"',code:gsub('%s+',' '):gsub('%( ','('),1,true)
      local plain=generate('data tagged; set orders; total=amount+id; run;',mode)
      assert.is_nil(plain:find('_sas_date_inputs',1,true))
    end
  end)

  it('uses DataFrame columns for aggregate NMISS and adjacent scalar steps',function()
    local code=generate([[
      data tagged;set orders;m=month(amount);run;
      proc sql;create table summary as select nmiss(m) as missing_count from tagged;quit;
    ]],'idiomatic',{spark_lazy_work=true})
    assert.matches('SAS.month(',code,1,true)
    assert.matches('F.count(F.when(',code,1,true)
    assert.is_nil(code:find('spark.sql(',1,true))
    assert.matches('df_tagged = _sas_date_inputs(df_orders, "amount").withColumn',code,1,true)
  end)

  it('projects guarded output after the window and snapshots repeated OUTPUT in order',function()
    local code=job([[
      data earlier later;set orders; prev=lag(amount);
        if prev then output later;else output earlier;run;
      data copies;set orders;by id;if first.id then output;amount=99;output;run;
    ]],{spark_lazy_work=true,observation_order={key='amount',source='metadata',stable=true,
      unique=true,sorted_by={'id'}}})
    assert.matches('df_later = df.filter(',code,1,true)
    assert.matches('df_earlier = df.filter(',code,1,true)
    assert.matches('F.explode(',code,1,true)
    assert.matches('lambda row: row.isNotNull()',code,1,true)
    assert.is_nil(code:find('.unionByName(',1,true))
  end)

  it('renders MEANS, SUMMARY and two-way FREQ for all three profiles',function()
    for _,profile in ipairs{'generic','minio-delta','minio-hive'} do
      local code=job([[
        proc means data=orders noprint;class id;var amount;
          output out=stats nmiss=nmis median=middle;run;
        proc summary data=orders nway;class id;var amount;output out=summary;run;
        proc freq data=orders;tables id*amount / missing outpct out=freqs;run;
      ]],{spark_profile=profile})
      for _,part in ipairs{'rows.cube(', 'F.grouping_id()', 'F.median(', 'F.count(F.when(',
          'rows.groupBy(', 'F.explode(', 'Window.partitionBy(', 'PCT_ROW', 'PCT_COL'} do
        assert.matches(part,code,1,true)
      end
    end
  end)
end)

describe('Idiomatic scalar execution',function()
  local function render(body)
    return generate(body,'idiomatic',{spark_lazy_work=true})
  end

  it('passes literal search options, holidays and PRX counts to native helpers',function()
    local code=render([[
      data chars;set orders;s=put(id,best12.);
        x=propcase(s,"-");y=translate(s,"ab","AB");z=findc(s,"a","ib");
        w=countc(s,"a","i");u=verify(s,"ab");h=holiday("Christmas",id);
        changed=prxchange("s/([a-z]+)/x/i",1,s);run;
      proc sql;select indexw(s,"ab"),findw(s,"ab"," ","i"),week(id,"v"),
        yrdif(id,amount,"ACT/ACT"),prxmatch("/[a-z]+/i",s) from chars;quit;]])
    for _,part in ipairs{'SAS.propcase(', 'SAS.translate(', 'SAS.findc(', 'SAS.verify(',
        'SAS.countc(', 'SAS.holiday("Christmas",','SAS.prxchange("s/([a-z]+)/x/i", 1,',
        'SAS.indexw(', 'SAS.findw(', 'SAS.week(', 'SAS.yrdif(', 'SAS.prxmatch('} do
      assert.matches(part,code,1,true)
    end
    for _,part in ipairs{'SAS-UDF-001','spark.sql(', 'F.expr(', 'F.call_udf('} do
      assert.is_nil(code:find(part,1,true),code)
    end
  end)

  it('deduplicates UDF warnings per step and leaves native steps clean',function()
    local code=render([[
      data a;set orders;x=gamma(amount);y=gamma(id);z=airy(id);run;
      data b;set a;w=week(id);run;
      proc sql;select irr(id,amount,id) as rate from b;quit;]])
    assert.equals(2,select(2,code:gsub('WARNING SAS%-UDF%-001','')))
    assert.matches('execution possible for AIRY, GAMMA.',code,1,true)
    assert.matches('execution possible for IRR.',code,1,true)
  end)

  it('flags dynamic modifiers and handle-based PRX calls',function()
    local code=render([[
      data a;set orders;s=put(id,best12.);p=prxparse("/a/");
        m=prxmatch(p,s);pos=findc(s,"a",s);day=holiday(s,id);run;]])
    assert.matches('SAS.scalar_findc(',code,1,true)
    assert.matches('F.call_udf(',code,1,true)
    assert.matches('execution possible for FINDC, HOLIDAY, PRXMATCH.',code,1,true)
  end)
end)

describe('Idiomatic grouped and binary output controls',function()
  local function native_job(source,options)
    local code=generate(source,'idiomatic',options or {spark_lazy_work=true})
    for _,token in ipairs{'spark.sql(','.selectExpr(','F.expr('} do
      assert.is_nil(code:find(token,1,true),code)
    end
    return code
  end

  it('keeps grouped calculations with distinct output names native across write policies',function()
    for _,policy in ipairs{'skip','preserve'} do
      local code=native_job([[
        proc sql;create table dst as select id+1 as next_id,sum(amount) as total
          from orders group by id order by next_id;quit;]],
        {spark_lazy_work=true,spark_write_order=policy})
      assert.matches('.groupBy(',code,1,true)
      assert.matches('F.sum(',code,1,true)
    end
  end)

  it('projects raw digest columns through an ordinary SELECT',function()
    local code=native_job([[
      data a;set orders;code=put(id,z8.);run;
      proc sql;create table dst as select md5(code) as d1,sha256(code) as d2 from a;quit;]])
    assert.matches('SAS.md5(',code,1,true)
    assert.matches('SAS.sha256(',code,1,true)
  end)

  it('aligns formatted hex strings in both set operations',function()
    for _,op in ipairs{'union','union all'} do
      local code=native_job([[
        data a;set orders;code=put(id,z8.);run;
        proc sql;create table dst as select put(md5(code),$hex32.) as digest from a ]]..
        op..[[ select put(md5(code),$hex32.) as other from a;quit;]])
      assert.matches('SAS.align_column_schema(',code,1,true)
    end
  end)
end)

describe('Idiomatic binary keys, grouped aliases and loop capabilities',function()
  local function compile(body)
    return compiler.transpile('data a; set orders; code=put(id,z8.); k=md5(code); run; '..body,
      {dialect='pyspark',schema_provider=schema,spark_fidelity='idiomatic',
       spark_lazy_work=true,spark_write_order='preserve'})
  end

  local function native(body)
    local result=compile(body)
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local code=result.sql.python
    for _,token in ipairs{'spark.sql(','.selectExpr(','F.expr(','F.call_udf(','SAS-UDF-001'} do
      assert.is_nil(code:find(token,1,true),code)
    end
    return code
  end

  it('aligns positional digest columns without text conversion',function()
    for _,op in ipairs{'union','union all'} do
      local code=native('proc sql; select k from a '..op..' select md5(code) as other from a order by k; quit;')
      assert.matches('binary=["k"]',code,1,true)
    end
  end)

  it('uses raw byte keys for FREQ and ordered SORT',function()
    local code=native('proc freq data=a; tables k / out=f; run; proc sort data=a out=b; by descending k; run;')
    assert.matches('.groupBy(',code,1,true)
    assert.matches('.orderBy(',code,1,true)
    assert.is_nil(code:find('F.rtrim(F.coalesce(F.col("k")',1,true))
  end)

  it('reserves grouped keys and user aliases before naming aggregates',function()
    local code=native([[proc sql;select sum(amount) as ID,count(*) as __sas_agg_1 from a
      group by id having sum(amount)>0 order by ID;quit;]])
    assert.matches('.alias("ID")',code,1,true)
    assert.matches('.alias("__sas_agg_1")',code,1,true)
    assert.matches('__sas_agg_1_',code,1,true)
  end)

  it('allows native Column helpers in counted loops with output',function()
    local code=native([[data dst; set a; do i=1 to 2;
      title=propcase(code);hits=countc(code,"a");pos=findw(code,"a");
      wk=week(amount);m=prxmatch("/a/i",code);output;end;run;]])
    for _,name in ipairs{'propcase','countc','findw','week','prxmatch'} do
      assert.matches('SAS.'..name..'(',code,1,true)
    end
  end)

  it('computes unchanged scalar arguments before the outermost fold',function()
    local result=compile([[data dst;set a;
      if id then do i=1 to 2;
        do j=1 to i;
          if i=j then do;
            z=gamma(amount); part=substrn(code,1,2); pos=findw(code,"a"," ","b");
          end;
          output;
        end;
      end;
    run;]])
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local code=result.sql.python
    local advance=assert(code:find('def advance_',1,true))
    for _,call in ipairs{'SAS.gamma(', 'SAS.substrn(', 'SAS.findw('} do
      assert.is_true(assert(code:find(call,1,true))<advance,call)
    end
  end)

  it('keeps changing Python calls and unverified patterns out of Spark lambdas',function()
    for _,expr in ipairs{'gamma(i)','substrn(code,i,2)','prxchange("s/a*/x/",-1,code)',
        'findw(code,put(i,1.)," ","b")','prxmatch("/[/",code)','prxmatch("/[z-a]/",code)',
        'prxmatch("/a**/",code)'} do
      local result=compile('data dst; set a; do i=1 to 2; x='..expr..';output;end;run;')
      assert.is_false(result.ok,expr)
      assert.equals('SPARK-DO-UDF',result.diagnostics[1].code)
    end
  end)

  it('does not freeze a scalar argument written later in the loop',function()
    local r=compile('data dst; set a; do i=1 to 2; z=gamma(amount); amount=amount+1;end;run;')
    assert.is_false(r.ok)
    assert.equals('SPARK-DO-UDF',r.diagnostics[1].code)
  end)

  it('distinguishes driver interval parameters from per-row intervals',function()
    local code=generate([[%let unit=year;data dst;set orders;x=intnx("&unit",amount,1);run;]],
      'idiomatic',{spark_lazy_work=true,retain_macros=true})
    assert.matches('SAS.intnx(sql_parameters',code,1,true)
    assert.is_nil(code:find('SAS-UDF-001',1,true))
    local result=compile('data dst; set a; x=intnx(code,amount,1);run;')
    assert.is_true(result.ok)
    assert.matches('SAS-UDF-001',result.sql.python,1,true)
  end)

  it('warns for substring writes and non-native regex forms',function()
    for _,stmt in ipairs{'substr(code,1,2)="XX"','x=prxmatch("/[/",code)',
        'x=prxchange("s/a*/x/",-1,code)','x=prxchange("s/a/$&/",-1,code)'} do
      local result=compile('data dst;set a;'..stmt..';run;')
      assert.is_true(result.ok,stmt)
      assert.matches('WARNING SAS-UDF-001',result.sql.python,1,true)
    end
  end)
end)

describe('DATA-step missing literals in idiomatic PySpark',function()
  local source=[[
    data work.test; set order.test;
    if date_of_order in ("",".") then tat="";
    if tat > 2 then tat_range="DELAYED";
    else if tat>=1 and tat<=2 then tat_range="ACCEPTABLE";
    else if tat>=0 and tat<=1 then tat_range="EARLY";
    run;]]

  it('handles both date storage types and existing or newly introduced TAT',function()
    for _,date in ipairs{'numeric','character'} do
      for _,tat in ipairs{'numeric','character','absent'} do
        local fields={{name='date_of_order',type=date,length=8}}
        if tat~='absent' then fields[2]={name='tat',type=tat,length=8} end
        local result=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,
          schema_provider={['order.test']=fields}})
        assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
        local code=result.sql.python
        assert.matches(date=='numeric' and '.isNull()' or '.isin("", ".")',code,1,true)
        assert.matches(tat=='numeric' and 'F.lit(None).cast("double")' or 'SAS.input(',code,1,true)
        assert.matches('"ACCEPTA"',code,1,true)
        for _,token in ipairs{'spark.sql(', 'F.expr(', 'SAS-UDF-001'} do
          assert.is_nil(code:find(token,1,true),code)
        end
      end
    end
  end)

  it('handles mixed numeric lists, negation and an ELSE clearing a numeric slot',function()
    local code=generate([[data dst;set orders;
      if id not in (1,"  "," . ",2) then amount=3;else amount="";
      if amount in (.) then flag=1; run;]],'idiomatic',{spark_lazy_work=true})
    assert.matches('.isin(1.0, 2.0)',code,1,true)
    assert.matches('F.lit(True)',code,1,true)
    assert.matches('.isNull()',code,1,true)
    assert.is_nil(code:find('spark.sql(',1,true))
  end)

  it('keeps strict checks and rejects unrelated mixed list elements',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local item=mode=='strict' and '""' or '"unrelated"'
      local result=compiler.transpile('data dst;set orders;if id in ('..item..') then amount=0;run;',
        {dialect='pyspark',schema_provider=schema,spark_fidelity=mode})
      assert.is_false(result.ok)
      assert.equals('SEM-IN-TYPE',result.diagnostics[1].code)
    end
  end)
end)

describe('Idiomatic MERGE presence filters and date dependencies',function()
  local function merge(condition,unique,after)
    local result=compiler.transpile('data dst;merge orders(in=x) delivery(in=y);by id;if '..condition..';'..
        (after or '')..'run;', {dialect='pyspark',spark_lazy_work=true,
      schema_provider={orders=schema['work.orders'],delivery={{name='id',type='numeric'},{name='rate',type='numeric'}}},
      observation_order=unique and {delivery={unique_by={'id'}}} or nil})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local code=result.sql.python
    assert.is_nil(code:find('spark.sql(',1,true))
    return code
  end

  it('selects left joins and keeps a uniqueness guard only when needed',function()
    for _,condition in ipairs{'x','x=1','1 eq x','(x=1)'} do
      local code=merge(condition,true)
      assert.matches('"left"',code,1,true)
      assert.matches('master["*"]',code,1,true)
      for _,token in ipairs{'__matched','assert_unique','.filter(','df_orders.select','df_delivery.select'} do
        assert.is_nil(code:find(token,1,true),code)
      end
    end
    assert.matches('SAS.assert_unique(',merge('x=1'),1,true)
    assert.matches('__matched',merge('x=1',true,'found=y;'),1,true)
  end)

  it('uses a reverse anti join for exactly the unmatched lookup rows',function()
    for _,condition in ipairs{'x=0 and y=1','y and not x','(1=y) and (0=x)'} do
      local code=merge(condition)
      assert.matches('lookup.join(master',code,1,true)
      assert.matches('"left_anti"',code,1,true)
      assert.matches('eqNullSafe',code,1,true)
      for _,token in ipairs{'assert_unique','SAS-MERGE-002','__matched','.filter('} do
        assert.is_nil(code:find(token,1,true),code)
      end
    end
    assert.matches('"full"',merge('x=0 or y=1'),1,true)
    assert.matches('"full"',merge('x=1 and y=1'),1,true)
  end)

  it('preserves output subsets and keeps new values separate from original slots',function()
    local code=merge('x=1',true,'keep id rate;')
    assert.is_nil(code:find('master["*"]',1,true))
    local filled=generate([[data dst; set orders; if missing(amount) then amount=0;
      if id=. then id=1;run;]],'idiomatic',{spark_lazy_work=true})
    assert.matches('F.coalesce(F.col("amount"), F.lit(0.0))',filled,1,true)
    assert.is_nil(filled:find('col_amount =',1,true))
    assert.is_nil(filled:find('col_id =',1,true))
  end)

  it('keeps nested date defaults and runtime overrides linked to the same LET',function()
    for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
      local code=generate([[
        %let yr=2024;
        %let start=mdy(3,31,&yr.);
        %let copy=&start.;
        %let literal='31MAR2024'd;
        %let alias=&literal.;
        %let yr=2025;
        %let first=%sysfunc(mdy(1,1,&yr.));
        data dst;set orders;d=&copy.;f=&first.;run;
      ]],'idiomatic',{spark_profile=profile,retain_macros=true})
      for _,token in ipairs{'SAS_START: date = date(SAS_YR, 3, 31)',
          'SAS_COPY: date = SAS_START','SAS_ALIAS: date = SAS_LITERAL','SAS_FIRST: int = (date(SAS_YR_2, 1, 1) - date(1960, 1, 1)).days',
          'sas_start = date(sas_yr, 3, 31)','sas_copy = sas_start',
          'sas_first = (date(sas_yr_2, 1, 1) - date(1960, 1, 1)).days'} do
        assert.matches(token,code,1,true)
      end
      assert.is_nil(code:find('Recompile SAS',1,true))
    end
  end)

  it('retains dependencies across SAS date expressions and parameter reassignments',function()
    local code=generate([[
      % let valdate=mdy(01,01,2026);
      % let date_2=mdy(MONTH(&valdate),15,YEAR(&valdate));
      % let date_3=INTNX("months",&date_2,-11,'sameday');
      %let valdate=mdy(03,31,2024);
      %let prior=intnx('month',&valdate,-1,'same');
      data dst;set orders;d=&date_3;p=&prior;run;
      proc sql;select &date_2 as d from orders;quit;
    ]],'idiomatic',{spark_lazy_work=true,retain_macros=true})
    for _,token in ipairs{'SAS_DATE_2 = SAS.macro_date(SAS_VALDATE, day=15)',
        'SAS_DATE_3 = SAS.macro_date(SAS_DATE_2, months=-11)',
        'SAS_PRIOR = SAS.macro_date(SAS_VALDATE_2, months=-1)',
        'sas_date_2 = SAS.macro_date(sas_valdate, day=15)',
        'sas_date_3 = SAS.macro_date(sas_date_2, months=-11)',
        'sas_prior = SAS.macro_date(sas_valdate_2, months=-1)',
        'F.lit(sql_parameters["sas_date_2"])','F.lit(sql_parameters["sas_date_3"])'} do
      assert.matches(token,code,1,true)
    end
    assert.is_nil(code:find('Recompile SAS',1,true))
    assert.is_nil(code:find('SAS_DATE_3: str',1,true))
  end)
end)

describe('MDY character arguments',function()
  it('converts numeric text in any position in DATA steps and PROC SQL',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local r=compiler.transpile([[
        data dates; set src; d=mdy(m,"29",'2024'); run;
        proc sql; create table dates2 as select mdy('2',m,y) as d from src; quit;
      ]],{dialect='pyspark',spark_fidelity=mode,
        schema_provider={src={{name='m',type='character',length=2},{name='y',type='character',length=4}}}})
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      assert.equals('numeric',r.semantic.output_schema['work.dates'][3].type)
      if mode=='idiomatic' then assert.matches('SAS.input(F.col("m"), "BEST32.")',r.sql.python,1,true) end
    end
  end)

  it('accepts quoted components in a macro date calculation',function()
    local code=generate([[
      %let leap=%sysfunc(mdy("02",'29',"2024"));
      data out; set orders; d=&leap.; run;
    ]],'idiomatic')
    assert.matches('23435',code,1,true)
  end)
end)

describe('PySpark SET observation bounds and counts',function()
  local function compile(body,mode,order)
    return compiler.transpile('data sample; set orders'..body..'; run;',{
      dialect='pyspark',spark_fidelity=mode or 'idiomatic',schema_provider=schema,
      observation_order=order})
  end
  local sequence={key='id',source='metadata',unique=true,stable=true}
  it('limits each SET source and flags missing observation order for review',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local r=compile('(obs=100)',mode)
      assert.is_true(r.ok)
      assert.matches('.limit(100)',r.sql.python,1,true)
      assert.matches('# WARNING SAS-ORDER-004',r.sql.python,1,true)
      assert.equals('SAS-ORDER-004',r.diagnostics[1].code)
      local ordered=compile('(firstobs=10 obs=100 drop=id)',mode,sequence)
      assert.is_true(ordered.ok)
      local compact=ordered.sql.python:gsub('%s+',''):gsub(',%)',')')
      assert.matches('.orderBy(F.col("id").asc_nulls_first()).offset(9).limit(91)',compact,1,true)
      assert.is_nil(ordered.sql.python:find('SAS-ORDER-004',1,true))
    end
  end)

  it('keeps a partial sort but asks for a tiebreaker',function()
    local r=compile('(firstobs=2)',nil,{sorted_by={{name='amount',descending=true}}})
    assert.is_true(r.ok)
    assert.matches('F.col("amount").desc_nulls_last()',r.sql.python,1,true)
    assert.matches('.offset(1)',r.sql.python,1,true)
    assert.matches('# WARNING SAS-ORDER-004',r.sql.python,1,true)
  end)

  it('counts the full input once only when needed and hides the temporary variable',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local unused=compile(' nobs=n',mode)
      assert.is_true(unused.ok)
      assert.is_nil(unused.sql.python:find('.count()',1,true))
      local r=compile('(obs=2) nobs=n; total=n; bigger=n+1',mode,sequence)
      assert.is_true(r.ok)
      assert.equals(1,select(2,r.sql.python:gsub('%.count%(%)','')))
      assert.equals(4,#r.semantic.output_schema['work.sample'])
      assert.is_nil(r.sql.python:find('.limit(2).count()',1,true))
    end
    local dead=compile(' nobs=n; unused=n; drop unused')
    assert.is_nil(dead.sql.python:find('.count()',1,true))
  end)

  it('supports empty and unbounded reads and rejects malformed bounds',function()
    assert.matches('.limit(0)',compile('(obs=0)').sql.python,1,true)
    assert.is_nil(compile('(obs=max)').sql.python:find('.limit(',1,true))
    for _,option in ipairs{'obs=-2','obs=1.5','obs=abc','firstobs=0','obs=1 obs=2','nobs=n'} do
      assert.is_false(compile('('..option..')').ok,option)
    end
  end)
end)

describe('Declaration-only DATA step variables',function()
  local function compile(body,mode)
    local r=compiler.transpile('data want; '..body..' run;',{
      dialect='pyspark',spark_fidelity=mode or 'idiomatic',schema_provider=schema})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    return r,r.semantic.output_schema['work.want']
  end

  it('preserves declaration order, widths, attributes and missing values in both modes',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local r,out=compile([[
        format Opened Closed date9. Status $12.;
        informat Comment $char5. Amount comma14.2;
        length Code $6 Balance 8;
        label Status='Application status';
      ]],mode)
      assert.equals(7,#out)
      assert.same({'Opened','Closed','Status','Comment','Amount','Code','Balance'},
        {out[1].name,out[2].name,out[3].name,out[4].name,out[5].name,out[6].name,out[7].name})
      assert.equals('date9.',out[1].format)
      assert.equals('numeric',out[2].type)
      assert.equals(12,out[3].length)
      assert.equals('Application status',out[3].label)
      assert.equals('character',out[4].type)
      assert.equals('$char5.',out[4].informat)
      assert.equals(5,out[4].length)
      assert.equals('comma14.2',out[5].informat)
      assert.equals(8,out[5].length)
      assert.equals(6,out[6].length)
      assert.equals('numeric',out[7].type)
      assert.equals('SAS-UNINITIALIZED',r.diagnostics[1].code)
      assert.equals('warning',r.diagnostics[1].severity)
      assert.matches('# WARNING SAS-UNINITIALIZED',r.sql.python,1,true)
    end
  end)

  it('keeps input values and assigned columns without an uninitialized warning',function()
    local r,out=compile('format amount 12.2; length id 8; set orders; informat id 8.; format note $5.; note="A";')
    assert.same({},r.diagnostics)
    assert.equals('amount',out[1].name)
    assert.equals('12.2',out[1].format)
    assert.equals('8.',out[2].informat)
    assert.equals(5,out[3].length)
  end)

  it('allows a missing-value check before assignment and keeps explicit LENGTH precedence',function()
    local r,out=compile('length text $15; format text $4.; informat id 8.; is_blank=missing(id);')
    assert.equals(15,out[1].length)
    assert.equals('$4.',out[1].format)
    assert.equals('numeric',out[3].type)
    assert.matches('SAS-UNINITIALIZED',r.sql.python,1,true)
  end)

  it('retains the schema for STOP and unconditional DELETE and rejects ordered STOP',function()
    for _,action in ipairs{'stop','delete'} do
      local r,out=compile('format created date9.; informat note $10.; '..action..';')
      assert.matches('.limit(0)',r.sql.python,1,true)
      assert.equals(2,#out)
    end
    local r=compiler.transpile('data want; set orders; if id=1 then stop; run;',
      {dialect='pyspark',spark_fidelity='idiomatic',schema_provider=schema})
    assert.is_false(r.ok)
  end)
end)

describe('PROC EXPORT',function()
  local function compile(source,mode,profile)
    return compiler.transpile(source,{dialect='pyspark',spark_fidelity=mode or 'idiomatic',
      spark_profile=profile or 'generic',schema_provider=schema})
  end

  it('emits file writes in program order without creating catalog outputs',function()
    local program=[[
      %let folder=s3a://reports/monthly;
      proc export data=orders(keep=amount) outfile="&folder./sales.csv" dbms=csv replace;
        delimiter='|'; putnames=no;
      run;
      proc export data=orders outfile="&folder./report.xlsx" dbms=xlsx;
        sheet="Bob's sales";
      run;
    ]]
    for _,mode in ipairs{'strict','idiomatic'} do
      for _,profile in ipairs{'generic','minio-delta'} do
        local r=compile(program,mode,profile)
        assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
        assert.is_true(r.sql.requires_python)
        assert.equals(0,#r.sql.statements)
        assert.equals(0,#r.sql.output_manifest.tables)
        local job=r.sql.python
        assert.is_true(assert(job:find('s3a://reports/monthly/sales.csv',1,true))<
          assert(job:find('s3a://reports/monthly/report.xlsx',1,true)))
        for _,part in ipairs{'dbms="csv"','replace=True','header=False','delimiter="|"',
            'dbms="xlsx"',[[sheet="Bob's sales"]]} do assert.matches(part,job,1,true) end
        assert.equals(1,select(2,job:gsub('from sas_runtime%.export import export_file','')))
        assert.equals(2,select(2,job:gsub('export_file%(','')))
      end
    end
  end)

  it('rejects unsupported export syntax before writing anything',function()
    for _,spec in ipairs{
        'dbms=xls outfile="a.xls"', 'dbms=csv outfile=fileref', 'dbms=csv',
        'dbms=csv outfile="x.csv"; sheet="not csv"', 'dbms=xlsx outfile="x.xlsx"; delimiter=","',
        'dbms=csv outfile="x"; putnames=maybe', 'dbms=xlsx outfile="x"; sheet="bad/name"',
        'dbms=csv outfile="x"; delimiter="++"', 'dbms=csv outfile="x"; putnames=yes; putnames=no',
        'dbms=csv outfile="x" replace replace'
    } do
      assert.is_false(compile('proc export data=orders '..spec..'; run;').ok,spec)
    end
  end)
end)

describe('Lazy WORK replacement and ordered match MERGE',function()
  local function build(source,options)
    options=options or {}
    options.dialect='pyspark'
    options.spark_fidelity='idiomatic'
    options.spark_profile='minio-delta'
    options.spark_lazy_work=options.spark_lazy_work~=false
    local customers={{name='id',type='numeric'},{name='region',type='character',length=12}}
    options.schema_provider={customers=customers,changes=customers,['mart.customers']=customers,
      transactions={{name='id',type='numeric'},{name='seq',type='numeric'},{name='amount',type='numeric'}}}
    return compiler.transpile(source,options)
  end
  local merge=[[data master; set customers; run;
    data master; merge work.master(in=a) changes(in=b); by id; if a; updated=b; run;]]
  local query=[[data txn; set transactions; run;
    proc sql; create table txn as select *,sum(amount) as total from work.txn group by id; quit;]]
  local function reject(source,options)
    local result=build(source,options)
    assert.is_false(result.ok)
    assert.equals('SEM-OVERWRITE',result.diagnostics[1].code)
  end
  it('resolves MERGE and SQL sources against the previous DataFrame and replaces their manifests',function()
    local result=build(merge..query,{spark_schema='analytics'})
    assert.is_true(result.ok)
    local code=result.sql.python
    assert.is_true(result.sql.requires_python)
    assert.matches('df_master_v1 = df_customers',code,1,true)
    assert.matches('input_master = df_master_v1.select(',code,1,true)
    assert.matches('df_txn_v1 = df_transactions',code,1,true)
    assert.matches('df_txn = %(%s+df_txn_v1%s+%.select',code)
    assert.is_nil(code:find('io.write(',1,true))
    assert.equals(2,#result.sql.output_manifest.tables)
    assert.equals('updated',result.semantic.output_schema['work.master'][3].name)
    assert.equals('total',result.semantic.output_schema['work.txn'][4].name)
  end)
  it('keeps permanent, dynamic, non-lazy and multi-target replacements guarded',function()
    reject(merge,{spark_lazy_work=false})
    reject(query,{spark_lazy_work=false})
    reject('data mart.customers; merge mart.customers changes; by id; run;')
    reject('data customers other; merge customers changes; by id; run;')
    reject('proc sql; create table mart.customers as select * from mart.customers; quit;')
    reject('%let m=customers; data work.&m.; merge work.&m. changes; by id; run;',{retain_macros=true})
    reject('%let m=customers; proc sql;create table work.&m. as select * from work.&m.;quit;',{retain_macros=true})
  end)
  it('carries a singleton-side update across repeated matches and resets at the next BY group',function()
    local source=[[
      proc sort data=transactions out=txn nodupkey; by id seq; run;
      data detail summary; set txn; output detail; if amount>0 then output summary; run;
      data combined; merge customers(in=a) detail(in=b); by id; if a and b;
        if amount<0 then region='NEG'; run;
    ]]
    local result=build(source)
    assert.is_true(result.ok)
    local code=result.sql.python
    assert.matches('F.row_number().over(sequence)',code,1,true)
    assert.matches('F.last(F.when(',code,1,true)
    assert.matches('Window.partitionBy%(F.col%("`id_%d+`"%)%).orderBy%(F.col%("`__sas_merge_position`"%)',code)
    assert.is_nil(code:find('SAS.assert_unique(',1,true))
    local duplicate=build((source:gsub('output detail','output detail; output detail')))
    assert.is_true(duplicate.ok)
    assert.matches('SAS.assert_unique(',duplicate.sql.python,1,true)
  end)
end)

describe('Sequential match MERGE',function()
  local function compile(orders,right,source)
    local function fields(last)
      return {{name='id',type='numeric'},{name='seq',type='numeric'},last}
    end
    return compiler.transpile(source or [[
      data want; merge a(drop=seq) b(drop=seq); by id; run;
    ]],{dialect='pyspark',spark_profile='generic',spark_fidelity='idiomatic',
      observation_order=orders,schema_provider={
        ['work.a']=fields({name='status',type='character',length=4}),
        ['work.b']=fields(right or {name='STATUS',type='character',length=6})}})
  end

  it('pairs ordered observations, retaining missing writes and the declared width',function()
    local order=metadata.order('dataset,sequence\nwork.a,seq\nwork.b,seq\n','order.csv')
    local result=compile(order,nil,[[
      data want; length status $3; merge a(drop=seq) b(drop=seq); by id; run;
    ]])
    assert.is_true(result.ok)
    local job=result.sql.python
    assert.matches('F.row_number().over(sequence)',job,1,true)
    assert.matches('rows.join(input_b, ["by_key", "position"], "full")',job,1,true)
    assert.matches('SAS.char_pad(F.col("STATUS"), 3)',job,1,true)
    assert.matches('F.coalesce(F.col("read_b_status"), F.col("read_a_status"))["value"]',job,1,true)
    assert.is_nil(job:find('spark.sql(',1,true))
    assert.is_nil(job:find('SAS.assert_unique',1,true))
  end)

  it('guards ambiguous input order and skips ranking for known unique inputs',function()
    local result=compile()
    assert.is_true(result.ok)
    assert.matches('F.raise_error(',result.sql.python,1,true)
    local unique={unique_by={'id'}}
    result=compile({['work.a']=unique,['work.b']=unique})
    assert.is_true(result.ok)
    assert.is_nil(result.sql.python:find('F.raise_error(',1,true))
    assert.is_nil(result.sql.python:find('Window.partitionBy(',1,true))
  end)

  it('rejects character and numeric values sharing a slot',function()
    local result=compile(nil,{name='status',type='numeric'})
    assert.is_false(result.ok)
    assert.equals('SEM-MERGE-COLUMN',result.diagnostics[1].code)
  end)
end)

describe('PySpark reference keys',function()
  local numbered='data numbered; set orders; format rn 11.; rn=_n_; run;'
  local function compile(source,options)
    options=options or {}
    options.dialect='pyspark'
    options.spark_fidelity='idiomatic'
    options.spark_row_number=options.spark_row_number or 'unique'
    options.schema_provider=schema
    return compiler.transpile(source,options)
  end

  it('stores one BIGINT key through projections, SQL aliases and a match merge',function()
    local result=compile(numbered..[[
      data ref; set numbered; keep rn amount; run;
      proc sql;
        create table joined as select a.rn as row_id,b.amount
        from numbered a left join ref b on a.rn=b.rn;
      quit;
      data merged; merge numbered(in=x) ref(rename=(amount=price)); by rn; if x; run;
    ]],{spark_native_inputs=false})
    assert.is_true(result.ok)
    local job=result.sql.python
    local _,count=job:gsub('monotonically_increasing_id','')
    assert.equals(1,count)
    assert.is_nil(job:find('Window.orderBy',1,true))
    assert.matches('(F.monotonically_increasing_id() + 1).alias("rn")',job,1,true)
    local tables=result.sql.output_manifest.tables
    assert.equals(4,#tables)
    for i,t in ipairs(tables) do
      local found
      for _,field in ipairs(t.columns) do
        if field.name==(i==3 and 'row_id' or 'rn') then found=field end
      end
      assert.equals('BIGINT',found.spark_type)
      if i==1 then assert.equals('11.',found.sas.format) end
    end
  end)

  it('binds repeated reads once and materializes lazy WORK keys',function()
    local repeated=compile('data want; set orders; rn=_n_; another=_n_; run;')
    assert.is_true(repeated.ok)
    local _,count=repeated.sql.python:gsub('monotonically_increasing_id','')
    assert.equals(1,count)
    local lazy=compile(numbered,{spark_lazy_work=true})
    assert.is_true(lazy.ok)
    assert.matches('.withColumn("rn", (F.monotonically_increasing_id() + 1)).localCheckpoint(eager=True)',
      lazy.sql.python,1,true)
  end)

  it('keeps ordinal behavior separate from reference keys',function()
    for _,statement in ipairs{'if _n_=1;', 'rn=_n_+1;', 'if amount then rn=_n_;'} do
      local result=compile('data x; set orders; '..statement..' run;')
      assert.is_false(result.ok)
      assert.equals('SEM-REFERENCE-ID',result.diagnostics[1].code)
    end
    local result=compile(numbered,{spark_row_number='sequential'})
    assert.is_false(result.ok)
    assert.equals('SEM-ORDER-REQUIRED',result.diagnostics[1].code)
  end)
end)

describe('COMPRESS and concatenation',function()
  local source=[[
    data text;
      set src;
      yr=compress(year(d));
      label=code || '-' || month(d);
      stamp=compress(put(dt,datetime20.),,'kd');
      if code||'X'='AB  X';
    run;
    proc sql;
      create table report as
      select compress(month(datepart(dt))) as mo,
             code||'X' as joined,
             compress(year(d)||put(month(d),z2.)) as period
      from src where code||'X'='AB  X';
    quit;
  ]]
  local fields={src={{name='d',type='numeric',format='DATE9.'},
    {name='dt',type='numeric',format='DATETIME20.'},{name='code',type='character',length=4}}}
  for _,mode in ipairs{'strict','idiomatic','spark'} do
    it('preserves input bytes and numeric conversion widths in '..mode,function()
      local opts={dialect='pyspark',schema_provider=fields}
      if mode=='spark' then opts.dialect='spark' else opts.spark_fidelity=mode end
      local r=compiler.transpile(source,opts)
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      local widths={}
      for _,columns in pairs(r.semantic.output_schema) do
        for _,c in ipairs(columns) do widths[c.name]=c.length end
      end
      assert.equals(12,widths.yr)
      assert.equals(17,widths.label)
      assert.equals(20,widths.stamp)
      assert.equals(12,widths.mo)
      assert.equals(5,widths.joined)
      assert.equals(14,widths.period)
      if mode=='idiomatic' then
        assert.matches('F.concat(',r.sql.python,1,true)
        assert.matches('SAS.compress(SAS.put(SAS.year(',r.sql.python,1,true)
      end
    end)
  end
end)

describe('Function calls in DATA step branches',function()
  local function compile(body,mode)
    return compiler.transpile('data dst;set src;'..body..'run;',{
      dialect='pyspark',spark_fidelity=mode,schema_provider={
        src={{name='flag',type='numeric'},{name='s',type='character',length=12}}}})
  end

  it('converts comparison results in either assignment arm to SAS numbers',function()
    for _,body in ipairs{
      "if flag then z=0; else z=(index(s,'a')>0);",
      "if flag then z=(index(s,'a')>0); else z=(length(s)>2);",
    } do
      local r=compile(body,'idiomatic')
      assert.is_true(r.ok)
      assert.equals('DOUBLE',r.sql.output_manifest.tables[1].columns[3].spark_type)
    end
  end)

  for _,mode in ipairs{'idiomatic','strict'} do
    it('applies declarations in nested DO groups to both branches in '..mode,function()
      local r=compile([[
        do;
          do i=1 to 2;
            if flag then do;
              length tag $8;
              format event yymmn6.;
              label event="Event month";
              informat event date9.;
              event=mdy(1,i,2024);
            end;
            else do;
              keep event tag;
              rename tag=label_text;
              tag=upcase(s);
            end;
            output;
          end;
        end;
      ]],mode)
      assert.is_true(r.ok)
      local cols=r.sql.output_manifest.tables[1].columns
      assert.equals(2,#cols)
      assert.equals('label_text',cols[1].name)
      assert.equals(8,cols[1].sas.length)
      assert.equals('event',cols[2].name)
      assert.equals('yymmn6.',cols[2].sas.format)
      assert.equals('date9.',cols[2].sas.informat)
      assert.equals('Event month',cols[2].sas.label)
    end)

    it('keeps regex captures local to the selected branch in '..mode,function()
      local start="re=prxparse('/(a)/');"
      for _,body in ipairs{
        'if prxmatch(re,s) then z=prxposn(re,1,s);',
        'if prxmatch(re,s)>0 then do; z=prxposn(re,1,s); g=prxparen(re); end;',
        'm=prxmatch(re,s); if m then z=prxposn(re,1,s);',
        'if flag then do; m=prxmatch(re,s); z=prxposn(re,1,s); end;',
      } do
        assert.is_true(compile(start..body,mode).ok,body)
      end
      for _,body in ipairs{
        'if flag then do; m=prxmatch(re,s); end; else z=prxposn(re,1,s);',
        'if flag then do; m=prxmatch(re,s); end; z=prxposn(re,1,s);',
        'if prxmatch(re,s) then z=prxposn(re,1,"different");',
      } do
        local r=compile(start..body,mode)
        assert.is_false(r.ok,body)
        assert.equals('FUNC-PRX-CAPTURE',r.diagnostics[1].code)
      end
    end)
  end
end)
