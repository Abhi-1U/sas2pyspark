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

local function column(name,kind) return {name=name,type='numeric',semantic_kind=kind} end
local function compile(source,options)
  options=options or {}
  local function fields(prefix,unit)
    return {column('daykey',unit),column('seq'),column(prefix..'_day','date'),
            column(prefix..'_stamp','datetime'),column('recorded','datetime')}
  end
  local order=metadata.order('dataset,sequence,sorted_by,unique_by\nwork.a,seq,daykey,\nwork.b,seq,daykey,'
    ..(options.sequential and '' or 'daykey')..'\nwork.c,seq,daykey,daykey\n','order.csv')
  local result=compiler.transpile(source,{
    dialect='pyspark',spark_lazy_work=true,spark_temporal_mode=options.mode or 'native',
    spark_native_inputs=not options.explicit,observation_order=order,
    schema_provider={a=fields('a',options.a),b=fields('b',options.b),c=fields('c',options.c)}
  })
  if options.conflict then
    assert.is_false(result.ok)
    assert.equals('SEM-TEMPORAL-CONFLICT',result.diagnostics[1].code)
    return
  end
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local job=result.sql.python
  if options.mode~='sas' then
    for _,token in ipairs{'numeric=True','_sas_date_inputs','SAS.sas_days(', 'SAS.sas_seconds('} do
      assert.is_nil(job:find(token,1,true),token)
    end
  end
  local fields={}
  for _,field in ipairs(result.sql.output_manifest.tables[options.output or 1].columns) do
    fields[field.name]=field.spark_type
  end
  return job,fields
end

describe('Native date and timestamp MERGE slots',function()
  local pair='data result; merge a(in=x drop=seq recorded) b(in=y drop=seq recorded); by daykey; '
  it('keeps full and left lookup joins native across derived assignments',function()
    for _,explicit in ipairs{false,true} do
      for _,guard in ipairs{'','if x;'} do
        local job,fields=compile(pair..guard..[[
          due=intnx('month',a_day,1,'same'); n=intck('day',a_day,b_day);
          logged=datepart(b_stamp); copied=a_stamp;
          run;
        ]],{b='date',explicit=explicit})
        assert.matches('master["daykey"].eqNullSafe(lookup["daykey"])',job,1,true)
        assert.matches('F.add_months(',job,1,true)
        assert.matches('F.datediff(',job,1,true)
        assert.matches('F.to_date(',job,1,true)
        assert.is_nil(job:find('master["a_day"].cast("double")',1,true))
        assert.is_nil(job:find('lookup["b_stamp"].cast("double")',1,true))
        assert.equals('DATE',fields.daykey)
        assert.equals('DATE',fields.due)
        assert.equals('DOUBLE',fields.n)
        assert.equals('TIMESTAMP',fields.copied)
      end
    end
  end)
  it('fills missing left-side calendar values with typed nulls in anti joins',function()
    local job=compile(pair..'if not x and y; run;',{a='date',explicit=true})
    assert.matches('"left_anti"',job,1,true)
    assert.matches('F.lit(None).cast("date").alias("a_day")',job,1,true)
    assert.matches('F.lit(None).cast("timestamp").alias("a_stamp")',job,1,true)
  end)
  it('propagates a unit inferred after MERGE to each contributing input',function()
    local job=compile([[data r;
      merge a(drop=seq recorded) b(drop=seq recorded) c(drop=seq recorded);
      by daykey;
      y=year(daykey); run;]])
    for _,prefix in ipairs{'a','b','c'} do
      assert.matches('SAS.date_frame, "'..prefix..'_day", "daykey"',job,1,true)
    end
    assert.matches('F.year(',job,1,true)
  end)
  it('types a derived WORK key at the MERGE read when a later DATEPART establishes units',function()
    for _,inputs in ipairs{'prior b(keep=daykey)', 'b(keep=daykey) prior'} do
      local source='data prior(keep=daykey); set a; daykey=seq+1; run; '..
        'data joined; merge '..inputs..'; by daykey; run; '..
        'data final; set joined; logged=datepart(daykey); run;'
      local job,first=compile(source)
      local _,merged=compile(source,{output=2})
      assert.equals('DOUBLE',first.daykey)
      assert.equals('TIMESTAMP',merged.daykey)
      assert.matches('df_prior.transform(SAS.datetime_frame, "daykey")',job,1,true)
      assert.matches('F.to_date(F.col("daykey"))',job,1,true)
    end
  end)
  it('preserves nullable timestamp reads and carried dates in a sequential merge',function()
    local job,fields=compile([[data r;
      merge a(drop=seq) b(drop=seq); by daykey;
      reported=datepart(recorded); run;]],{sequential=true,b='date'})
    assert.matches('F.struct(F.col("recorded").alias("value"))',job,1,true)
    assert.matches('F.last(F.col("read_b_b_day"), ignorenulls=True).over(history)',job,1,true)
    assert.equals('TIMESTAMP',fields.recorded)
    assert.equals('DATE',fields.reported)
  end)
  it('diagnoses incompatible units in native mode only',function()
    compile(pair..'run;',{conflict=true,a='date',b='datetime'})
    local _,fields=compile(pair..'run;',{mode='sas',a='date',b='datetime'})
    assert.equals('DOUBLE',fields.daykey)
  end)
end)
