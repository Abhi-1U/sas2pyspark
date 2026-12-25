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

local function generate(source)
  local r=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true})
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql.python
end

describe('Source-based PySpark names',function()
  it('separates OUTPUT bookkeeping from SAS slots and preserves each intermediate read',function()
    local job=generate([[
      data observations;
        site=0; snapshots=0;
        do visit=1 to 2;
          site=site+1;
          site=site+1;
          snapshots=snapshots+1;
          if site>2 then output;
          if site>=4 then leave;
        end;
      run;
    ]])
    for _,s in ipairs{
      'def advance_visit(state, current_visit):',
      'next_site = (SAS.finite(state["slot_site"] + F.lit(1.0)))',
      'next_site_2 = (SAS.finite(next_site + F.lit(1.0)))',
      'updated.withField("slot_site", next_site_2)',
      'snapshot["slot_snapshots"].alias("slot_snapshots")',
      'array<struct<site:int,slot_site:double,slot_snapshots:double,slot_visit:double>>',
      'temp_if_condition = ', 'leave_if = F.when(',
    } do assert.matches(s,job,1,true) end
  end)

  it('preserves closures over an outer index when both loops update the same slot',function()
    local job=generate([[
      data accumulated; total=0;
        do month=1 to 2;
          total=total+month;
          do day=1 to 2;
            total=total+day+month;
            if day=2 then output;
          end;
        end;
      run;
    ]])
    assert.matches('def advance_month(state, current_month):',job,1,true)
    assert.matches('def advance_day(state_2, current_day):',job,1,true)
    assert.matches('next_total_2 = (SAS.finite(SAS.finite(state_2["slot_total"] + current_day) + current_month))',job,1,true)
    assert.matches('advance_day_result = SAS.do_fold(',job,1,true)
  end)

  it('uses separate callbacks and local scopes for consecutive loops reusing a Python keyword',function()
    local job=generate([[
      data checks; total=0;
        do pass=1 to 2; total=total+pass; end;
        do pass=1 to 3; total=total+pass; if total>7 then leave; end;
      run;
    ]])
    assert.matches('def advance_pass(state, current_pass):',job,1,true)
    assert.matches('return {"slot_total": next_total, "slot_pass": current_pass}',job,1,true)
    assert.matches('def advance_pass_2(state, current_pass):',job,1,true)
    assert.matches('updated.withField("slot_total", next_total)',job,1,true)
  end)

  it('disambiguates a repeated MERGE source and collisions between dataset and column names',function()
    local job=generate([[
      data a; id=1; flag=2; b_c=13; run;
      data a_b; id=1; flag=.; c=17; run;
      data joint; merge a(in=x) a_b(in=y); by id; both=x and y; run;
      data twice; merge a(in=x) a(in=y); by id; both=x and y; run;
    ]])
    for _,s in ipairs{
      'input_a = df_a.select(', 'input_a_b = df_a_b.select(', 'input_a_2 = df_a.select(',
      'F.col("read_a_b_c")["value"].alias("b_c")',
      'F.col("read_a_b_c_2")["value"].alias("c")',
      'F.coalesce(F.col("read_a_b_flag"), F.col("read_a_flag"))["value"]',
      'F.col("read_a_2_id").isNotNull()', 'F.col("read_a_id").isNotNull()',
    } do assert.matches(s,job,1,true) end
  end)
end)
