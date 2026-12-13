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

local lpeg = require('lpeg')
local T = require('sas2pyspark.lexer.tokens')

local function types(tokens)
  local out = {}
  for _, t in ipairs(tokens) do out[#out+1] = t.type end
  return out
end
local function values(tokens, typ)
  local out = {}
  for _, t in ipairs(tokens) do
    if t.type == typ then out[#out+1] = t.value end
  end
  return out
end
local function check_consistency(source, tokens)
  assert.equals('eof', tokens[#tokens].type)
  assert.equals(#source+1, tokens[#tokens].span.start_offset)
  assert.equals(#source+1, tokens[#tokens].span.end_offset)
  local last = 1
  for _, t in ipairs(tokens) do
    local s = t.span
    assert.is_true(s.start_offset >= last)
    assert.is_true(s.end_offset >= s.start_offset)
    assert.equals(source:sub(s.start_offset, s.end_offset-1), t.raw)
    assert.is_true(s.start_line <= s.end_line)
    if s.start_line == s.end_line then
      assert.is_true(s.start_col <= s.end_col)
    end
    last = s.end_offset
  end
end

describe('sas2pyspark lexer tokens', function()
  it('recognizes keywords case insensitively with proper boundaries', function()
    assert.equals('data', lpeg.match(T.kw('data'), 'DaTa;'))
    assert.is_nil(lpeg.match(T.kw('data'), 'database'))
    assert.equals('format', lpeg.match(T.kw('FORMAT'), 'fOrMaT '))
    local tokens = T.tokenize('DaTa x; Set y;')
    assert.equals('DaTa', tokens[1].raw)
    assert.equals('data', tokens[1].value.key)
  end)

  it('maintains consistent offsets for no-whitespace, mixed case input', function()
    local src = 'x=1;y=2;\r\nDaTa z;'
    local ts, ds = T.tokenize(src)
    assert.same({}, ds)
    check_consistency(src, ts)
    assert.same({'identifier','operator','number','terminator',
      'identifier','operator','number','terminator',
      'identifier','identifier','terminator','eof'}, types(ts))
    assert.equals(2, ts[9].span.start_line)
    assert.equals(1, ts[9].span.start_col)
  end)

  it('keeps operators and mnemonic operators separate from source spelling', function()
    local src = 'a<>b; a><b; a^=b; a ne b; x**2; y*z;'
    local ts = T.tokenize(src)
    check_consistency(src, ts)
    assert.same({'<>','><','^=','ne','**','*'}, values(ts,'operator'))
    assert.equals('<>', lpeg.match(T.op, '<>foo'))
    assert.equals('ne', lpeg.match(T.op, 'NE '))
    assert.is_nil(lpeg.match(T.kw('ne'), 'next'))
  end)

  it('distinguishes normal first identifier from FIRST./LAST. references', function()
    local ts = T.tokenize('first=1; by dept; if first.dept then x=2; LAST.dept;')
    assert.equals('identifier', ts[1].type)
    local refs = values(ts,'first_last_ref')
    assert.equals(2, #refs)
    assert.equals('first', refs[1].group)
    assert.equals('dept', refs[1].variable.key)
    assert.equals('last', refs[2].group)
  end)

  it('handles name literals, decoded names, and overlength warning', function()
    local src = "'Gross Premium'n = 4; " .. string.rep('a',33) .. '=1;'
    local ts, ds = T.tokenize(src)
    check_consistency(src, ts)
    assert.equals(true, ts[1].value.quoted)
    assert.equals('gross premium', ts[1].value.key)
    assert.equals("'Gross Premium'n", ts[1].raw)
    assert.equals('LEX-020', ds[1].code)
    assert.equals('warning', ds[1].severity)
    assert.equals(33, #ts[5].value.key)
  end)

  it('captures raw DATALINES and does not treat their semicolons as statements', function()
    local src = 'data x;\ndatalines;\ndata x; set y;\n123;abc\n;\nrun;'
    local ts, ds = T.tokenize(src)
    check_consistency(src, ts)
    assert.same({}, ds)
    local raw
    for _, t in ipairs(ts) do if t.type == 'raw_region' then raw=t end end
    assert.is_not_nil(raw)
    assert.matches('data x; set y;',raw.value.data,1,true)
    assert.is_true(raw.value.terminated)
    assert.equals(2, #values(ts,'terminator')) -- DATA header and RUN terminators; raw delimiter stays inside raw token
  end)

  it('recognizes DATALINES4 with semicolons inside raw data', function()
    local src='cards4;\na;b;c\n;;\n;;;;\nrun;'
    local ts = T.tokenize(src)
    assert.equals('raw_region',ts[1].type)
    assert.equals('a;b;c\n;;\n',ts[1].value.data)
    assert.equals('identifier',ts[2].type)
    check_consistency(src,ts)
  end)

  it('rejects macros outside literals but not inside double-quoted strings', function()
    local src='%let x=1; &name; "%let &name"; %* macro ;'
    local ts, ds = T.tokenize(src)
    check_consistency(src,ts)
    local count=0
    for _, d in ipairs(ds) do if d.code=='LEX-010' then count=count+1 end end
    assert.equals(3,count)
    assert.equals('"%let &name"',values(ts,'string')[1])
  end)

  it('captures formats only inside a FORMAT/INFORMAT statement heuristic', function()
    local src='FORMAT salary DOLLAR12.2 date9. $CHAR10. 8.; x=8.;'
    local ts = T.tokenize(src)
    check_consistency(src,ts)
    assert.same({'DOLLAR12.2','date9.','$CHAR10.','8.'},values(ts,'format_spec'))
    assert.equals('number',ts[#ts-2].type)
    assert.equals('DOLLAR12.2',lpeg.match(T.format_spec,'DOLLAR12.2 '))
    assert.is_nil(lpeg.match(T.format_spec,'salary '))
  end)

  it('recognizes missing vs decimal vs dotted and allows parser composition', function()
    local ts = T.tokenize('x=.A; y=.5; a=b.c;')
    assert.same({'.A'},values(ts,'missing'))
    assert.same({'.5'},values(ts,'number'))
    local d=values(ts,'dotted_name')
    assert.equals('b.c',d[1].raw)
    assert.equals('lib.member',lpeg.match(T.dotted_name,'lib.member').raw)
  end)

  it('skips statement comments but preserves multiplication and exponentiation', function()
    local src='* comment x**2; x=2*3; /* block ; */ y=2**3;'
    local ts, ds = T.tokenize(src)
    assert.same({}, ds)
    check_consistency(src,ts)
    assert.same({'=','*','=','**'},values(ts,'operator'))
    assert.equals(2,#values(ts,'terminator'))
  end)

  it('reports unterminated block comments and unrecognized characters', function()
    local ts, ds=T.tokenize('x=@; /*oops')
    assert.equals('LEX-099',ds[1].code)
    assert.equals('LEX-001',ds[2].code)
    assert.equals('eof',ts[#ts].type)
  end)

  it('handles a synthetic ~1 MB token stream in a generous CI limit', function()
    local src=string.rep('abcdefghijklmno=123456789012345;\n',32000)
    local start=os.clock()
    local ts, ds=T.tokenize(src)
    assert.same({},ds)
    check_consistency(src,ts)
    assert.is_true(os.clock()-start < 90)
  end)
end)
