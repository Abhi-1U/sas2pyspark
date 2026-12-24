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
local schema={events={
  {name='seq',type='numeric'}, {name='category',type='character',length=10},
  {name='amount',type='numeric'}, {name='region',type='character',length=3}}}

local function convert(source,mode)
  return compiler.transpile(source,{dialect='pyspark',standalone=true,fail_on_incomplete=true,
    schema_provider=schema,spark_profile='minio-delta',spark_code_style='clean',
    spark_fidelity=mode or 'idiomatic',spark_lazy_work=mode~='strict',spark_native_inputs=mode~='strict'})
end
local function accepted(source,mode)
  local r=convert(source,mode)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  for _,dep in ipairs{'sas_runtime','addPyFile','openpyxl','mpmath','matplotlib','pandas','NotImplementedError'} do
    assert.is_nil(r.sql.python:find(dep,1,true),dep)
  end
  return r.sql.python,r.semantic.output_schema,r.diagnostics
end

describe('Standalone reporting procedures',function()
  for _,mode in ipairs{'strict','idiomatic'} do
    it('generates only listing helpers for PRINT in '..mode,function()
      local py,_,issues=accepted([[
        data labeled; set events; label amount="Net income"; run;
        proc print data=labeled label; by region; var seq amount; sum amount; run;
      ]],mode)
      assert.matches('Net income',py,1,true)
      assert.matches('def report_print(',py,1,true)
      assert.matches('queries.append(',py,1,true)
      assert.is_nil(py:find('def _chart(',1,true))
      assert.is_nil(py:find('def report_table(',1,true))
      assert.equals('SAS-PRINT-ORDER',issues[#issues].code)
      local _,_,noobs=accepted('proc print data=events; id seq; var amount; run;',mode)
      assert.equals(0,#noobs)
    end)
    it('plans detail, grouped and projected REPORT results in '..mode,function()
      local py,tables=accepted([[
        proc report data=events nowd; column category amount; run;
        proc report data=events nowindows missing out=grouped;
          column category amount;
          define category / group descending;
          define amount / analysis mean "Mean amount";
          rbreak after / summarize;
        run;
        proc report data=events out=details(keep=category seq rename=(seq=id)) noprint;
          columns category seq amount; define seq / order; run;
      ]],mode)
      assert.matches('def report_table(',py,1,true)
      assert.is_nil(py:find('def report_tabulate(',1,true))
      assert.equals('category',tables['work.grouped'][1].name)
      assert.equals('_BREAK_',tables['work.grouped'][3].name)
      assert.equals(2,#tables['work.details'])
      assert.equals('id',tables['work.details'][2].name)
    end)
    it('resolves TABULATE cross-classifications and statistic lists in '..mode,function()
      local py,tables=accepted([[
        proc tabulate data=events; class category region; table category,region; run;
        proc tabulate data=events out=stats missing;
          class region category; var amount;
          table region*category all,amount*(sum n mean nmiss);
        run;
      ]],mode)
      local cols=tables['work.stats']
      assert.equals(9,#cols)
      assert.equals('_TYPE_',cols[3].name)
      assert.equals(2,cols[3].length)
      assert.equals('amount_Sum',cols[6].name)
      assert.equals('amount_NMiss',cols[9].name)
      assert.matches('def report_tabulate(',py,1,true)
      assert.is_nil(py:find('def _chart(',1,true))
    end)
    it('renders just the required chart families in '..mode,function()
      local bars=accepted([[
        proc sgplot data=events; vbar category / response=amount stat=mean; run;
        proc gchart data=events; hbar seq / discrete; run;
      ]],mode)
      assert.matches('def report_bars(',bars,1,true)
      assert.matches('def _bar_svg(',bars,1,true)
      assert.is_nil(bars:find('def report_histogram(',1,true))
      assert.is_nil(bars:find('def _point_svg(',1,true))
      local other=accepted([[
        proc sgpanel data=events; panelby region; histogram amount; run;
        proc sgplot data=events; scatter x=seq y=amount; run;
      ]],mode)
      assert.matches('def report_histogram(',other,1,true)
      assert.matches('def report_points(',other,1,true)
      assert.is_nil(other:find('def report_bars(',1,true))
    end)
  end
  it('rejects unsupported layouts, missing variables and invalid chart options',function()
    for _,source in ipairs{
      'print data=events; var unknown;',
      'print data=events; sum category;',
      'print data=events out=listing;',
      'print data=events noobs obs="Row";',
      'report data=events; define category / across;',
      'report data=events; define category / group; define category / order;',
      'report data=events; define category / analysis;',
      'report data=events; column amount; define category / group;',
      'report data=events; column category amount; rbreak before / summarize;',
      'tabulate data=events; class category; var amount; table category,amount*unknown;',
      'tabulate data=events; class category; var amount; table category*,amount;',
      'tabulate data=events; class category; var amount; table category amount;',
      'tabulate data=events; class category region; table category;',
      'sgpanel data=events; histogram amount;',
      'sgplot data=events; panelby region; vbar amount;',
      'sgplot data=events; vbar category; hbar region;',
      'sgplot data=events; vbar category / stat=sum;',
      'sgplot data=events; histogram amount / binwidth=0;',
      'sgplot data=events; scatter x=category y=amount;',
      'gchart data=events; vbar amount;',
      'gchart data=events; vbar category / type=percent;',
    } do
      local r=convert('proc '..source..' run;')
      assert.is_false(r.ok,source)
      assert.is_nil(r.sql)
    end
  end)
end)
