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

local compiler = require('sas2pyspark')
local spark_output = require('sas2pyspark.dialects.spark_output')
local json = require('sas2pyspark.output_manifest')

local function storage_types(output)
  local types={}
  for _,column in ipairs(output.columns) do types[column.name]=column.spark_type end
  return types
end

describe('Dates at the permanent Delta write boundary',function()
  it('changes only known calendar fields of permanent results',function()
    local columns={
      {name='started',type='numeric',format='DATE9.'},
      {name='expiry',type='numeric',format='yymmdd10'},
      {name='parsed',type='numeric',informat='anydtdte.'},
      {name='reported',type='numeric',semantic_kind='date'},
      {name='timestamp',type='numeric',format='datetime20.'},
      {name='time',type='numeric',format='time8.'},
      {name='due_date',type='numeric'},
      {name='text',type='character',length=9,format='DATE9.'},
    }
    for i,c in ipairs(columns) do c.varnum=i; columns[i]=spark_output.map_column(c,'idiomatic') end
    local raw={version=1,dialect='spark',tables={
      {name_parts={'Bare'},columns=columns},{name_parts={'WORK','Current'},columns=columns},
      {name_parts={'warehouse','Current'},columns=columns},{name_parts={'Temp','Current'},columns=columns}
    }}
    local manifest=spark_output.delta_manifest(raw)
    local expected={started='DATE',expiry='DATE',parsed='DATE',reported='DATE',
      timestamp='DOUBLE',time='DOUBLE',due_date='DOUBLE',text='STRING'}
    assert.same(expected,storage_types(manifest.tables[3]))
    for _,i in ipairs{1,2,4} do
      assert.same(storage_types(raw.tables[i]),storage_types(manifest.tables[i]))
    end
    assert.equals('DOUBLE',raw.tables[3].columns[1].spark_type)
    assert.equals('1960-01-01',manifest.tables[3].columns[1].sas.temporal.epoch)
    assert.matches('"spark_type": "DATE"',json.encode(manifest),1,true)
  end)

  local source=[[
data rows;
  infile datalines dsd dlm='|';
  input id event :date9. amount;
  format event date9.;
datalines;
1|05JAN2026|12
2|31DEC1959|6
;
run;
proc sort data=rows out=sorted; by id; run;
data copied;
  set sorted;
  format due date9.;
  due = event + 30;
  days = due - event;
  original = event;
  deadline = due;
  label = put(event, yymmddn8.);
run;
proc rank data=copied out=ranked descending; var amount; ranks pos; run;
proc means data=copied noprint;
  var event;
  output out=archive.stats min=earliest max=latest sum=total n=n range=days std=deviation mean=average;
run;
proc summary data=copied; var event; output out=archive.mixed; run;
proc sql;
  create table ranked as select *, sum(amount) as total from ranked group by id;
  create table archive.bounds as select min(event) as earliest, max(due) as latest,
    count(event) as n, sum(event) as total from ranked;
  create table archive.saved as select * from ranked;
quit;
]]

  local function compile(format)
    local result=compiler.transpile(source,{dialect='pyspark',spark_fidelity='idiomatic',
      spark_profile='minio-delta',spark_schema='analytics',spark_lazy_work=true,spark_work_format=format})
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local tables={}
    for _,t in ipairs(result.sql.output_manifest.tables) do
      tables[table.concat(t.name_parts,'.')]=storage_types(t)
    end
    return tables
  end

  it('preserves dates through SET, SORT, RANK and SQL with numeric intervals',function()
    local tables=compile()
    assert.equals('DOUBLE',tables['work.rows'].event)
    assert.equals('DOUBLE',tables['work.sorted'].event)
    assert.equals('DOUBLE',tables['work.ranked'].due)
    assert.same({event='DATE',due='DATE',original='DATE',deadline='DATE',
      id='DOUBLE',days='DOUBLE',amount='DOUBLE',label='STRING',pos='DOUBLE',total='DOUBLE'},
      tables['analytics.saved'])
    assert.same({earliest='DATE',latest='DATE',n='DOUBLE',total='DOUBLE'},tables['analytics.bounds'])
  end)

  it('keeps summary counts, durations and mixed statistics numeric',function()
    local tables=compile()
    assert.same({_TYPE_='DOUBLE',_FREQ_='DOUBLE',earliest='DATE',latest='DATE',total='DOUBLE',
      n='DOUBLE',days='DOUBLE',deviation='DOUBLE',average='DOUBLE'},tables['analytics.stats'])
    assert.equals('DOUBLE',tables['analytics.mixed'].event)
  end)

  it('keeps the same date types when SAS text padding is requested',function()
    assert.same(compile(),compile('sas'))
  end)
end)
