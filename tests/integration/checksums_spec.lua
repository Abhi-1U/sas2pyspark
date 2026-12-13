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
local function compile(source,options)
  local r=compiler.transpile(source,options or {dialect='pyspark',spark_fidelity='idiomatic'})
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql
end

describe('Spark checksum expressions',function()
  it('preserves digest byte widths and SAS display formats in manifests',function()
    local widths={MD5=16,SHA1=20,SHA224=28,SHA256=32,SHA384=48,SHA512=64}
    for name,width in pairs(widths) do
      local job=compile(("data x; d=%s('abc'); format d $hex%d.; text=put(d,$hex.); run;"):format(name,2*width))
      local fields=job.output_manifest.tables[1].columns
      assert.equals('BINARY',fields[1].spark_type)
      assert.equals(width,fields[1].sas.length)
      assert.equals('$hex'..(2*width)..'.',fields[1].sas.format)
      assert.equals('STRING',fields[2].spark_type)
      assert.equals(2*width,fields[2].sas.length)
      assert.matches('SAS.'..name:lower()..'(',job.python,1,true)
    end
  end)

  it('recognizes the nested character checksum idiom in DATA steps and PROC SQL',function()
    local source=[[
      data x; length code $5; code='abc';
        check1=put(sha256(code),$hex64.);
        check2=put(sha256(catx('|',code,'xy')),$hex64.);
      run;
      proc sql;create table y as select sha256(code) as raw, put(sha256(code),$hex64.) as printable from x;quit;
    ]]
    local job=compile(source)
    assert.matches('SAS.put(SAS.sha256(SAS.fixed_bytes(col_code, 5)), "$HEX64.")',job.python,1,true)
    assert.matches('SAS.sha256(SAS.catx(',job.python,1,true)
    assert.equals('BINARY',job.output_manifest.tables[2].columns[1].spark_type)
    assert.equals('STRING',job.output_manifest.tables[2].columns[2].spark_type)
    for _,dialect in ipairs({'spark','pyspark'}) do
      local strict=compile(source,{dialect=dialect})
      for _,stmt in ipairs(strict.statements) do
        assert.matches('UNHEX(SHA2(',stmt.sql,1,true)
        assert.matches("5, X'20'",stmt.sql,1,true)
      end
    end
  end)

  it('distinguishes numeric integer and IEEE double formats',function()
    local job=compile('data test; a=put(-150,hex.); b=put(1.5,HEX16.);run;')
    assert.matches('"HEX8."',job.python,1,true)
    assert.matches('"HEX16."',job.python,1,true)
    assert.matches('doubleToRawLongBits',job.statements[1].sql,1,true)
  end)

  it('rejects incorrect arity, types and formats',function()
    for _,expr in ipairs({"sha256(1)","md5('a','b')","put(sha256('a'),hex64.)",
        "put(2,$hex8.)","put(2,hex17.)","put(2,hex8.1)","put('a',$hex0.)","put('a',$hex32768.)"}) do
      local r=compiler.transpile('data t; x='..expr..'; run;',{dialect='pyspark'})
      assert.is_false(r.ok,expr)
      assert.matches('FUNC-',r.diagnostics[1].code,1,true)
    end
  end)
end)
