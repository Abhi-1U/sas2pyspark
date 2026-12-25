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

local grammar=require('sas2pyspark.parser.grammar')
local nodes=require('sas2pyspark.ast.nodes')

local function statements(source)
  local ast,issues=grammar.parse('data result; '..source..' run;')
  assert.same({},issues)
  local ok,message=nodes.assert_node_shape(ast)
  assert.is_true(ok,message)
  return ast.units[1].statements
end

describe('DATA-step conditional DO syntax',function()
  it('allows a WHILE or UNTIL after a counted range and optional BY',function()
    local body=statements([[
      do yr = 1 to 5 wHiLe (projected < 2000);
        projected = round(projected * 1.15, 0.01);
      end;
      do k = 10 to 1 by -3 until (steps >= 20);
        steps + k;
      end;
    ]])
    assert.equals(2,#body)
    assert.equals('CountedDo',body[1].tag)
    assert.equals('yr',body[1].index.key)
    assert.equals('while',body[1].test)
    assert.equals('BinaryExpr',body[1].condition.tag)
    assert.equals('until',body[2].test)
    assert.equals('UnaryExpr',body[2].increment.tag)
    assert.equals('SumStatement',body[2].statements[1].tag)
  end)

  it('rejects malformed range conditions and multiple clauses',function()
    for _,tail in ipairs{'while ()','until (i > 2','while (i) until (j)',', 7 to 9'} do
      local _,issues=grammar.parse('data result; do i = 1 to 5 '..tail..'; output; end; run;')
      assert.is_true(#issues>0,tail)
    end
  end)

  it('nests WHILE and UNTIL and pairs each END with its loop',function()
    local body=statements([[
      do WhIlE ((x+1) < max(3, y) and i < 5);
        do until (x >= y);
          x = x + 1;
          if x = 2 then continue;
        end;
        i = i + 1;
      end;
      z = x;
    ]])
    assert.equals(2,#body)
    local outer=body[1]
    assert.equals('ConditionalDo',outer.tag)
    assert.equals('while',outer.test)
    assert.equals('BinaryExpr',outer.condition.tag)
    assert.equals(2,#outer.statements)
    local inner=outer.statements[1]
    assert.equals('ConditionalDo',inner.tag)
    assert.equals('until',inner.test)
    assert.equals('Continue',inner.statements[2].then_body.tag)
    assert.equals(4,inner.statements[2].then_body.span.start_line)
  end)

  it('keeps loop keywords available as variable names',function()
    for _,index in ipairs{'while','until'} do
      local loop=statements('do '..index..' = 1 to 3; continue = 1; end;')[1]
      assert.equals('CountedDo',loop.tag)
      assert.equals(index,loop.index.key)
      assert.equals('Assignment',loop.statements[1].tag)
    end
  end)

  it('diagnoses malformed conditions without unrelated END errors',function()
    for _,case in ipairs{{'while ()','PAR-103'},{'while x > 0','PAR-101'},{'until (x','PAR-101'}} do
      local _,issues=grammar.parse('data result; do '..case[1]..'; x = 1; end; run;')
      assert.equals(1,#issues)
      assert.equals(case[2],issues[1].code)
    end
  end)
end)
