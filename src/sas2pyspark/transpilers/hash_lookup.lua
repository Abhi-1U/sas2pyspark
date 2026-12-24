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

-- Each lookup produces at most one record per normalized key. With a known
-- sequence use the first (or last) observation. Otherwise require uniqueness.
local M={}

function M.relation(d,source,lookups,table_name)
  local q=d.quote_identifier
  local function attr(prefix,col) return prefix..'.'..q(col.source_name or col.name) end
  local function key(prefix,col) return d.render_partition_key(attr(prefix,col),col.type) end
  local select,joins={'driving.*'},{}
  for i,h in ipairs(lookups) do
    local alias='h'..i
    local fields,partition,conditions,order,values={},{},{},{},{}
    for j,k in ipairs(h.keys) do
      local value=key('lookup_src',k.lookup)
      fields[#fields+1]=value..' AS k'..j
      partition[#partition+1]=value
      conditions[j]=key('driving',k.input)..' <=> '..alias..'.k'..j
    end
    select[#select+1]='IF('..alias..'.ordinal IS NULL, 1D, 0D) AS '..q(h.rc)
    for j,value in ipairs(h.payload) do
      fields[#fields+1]=attr('lookup_src',value.column)..' AS v'..j
      select[#select+1]=alias..'.v'..j..' AS '..q(value.name)
    end
    for j,term in ipairs(h.order) do
      local value=key('lookup_src',term.column)
      values[j]=value
      order[j]=value..(term.descending~=h.replace and ' DESC' or ' ASC')
    end
    local group='PARTITION BY '..table.concat(partition,', ')
    local terms=#order>0 and table.concat(order,', ') or table.concat(partition,', ')
    fields[#fields+1]='ROW_NUMBER() OVER ('..group..' ORDER BY '..terms..') AS ordinal'
    local tie=group..(#order>0 and ', '..table.concat(values,', ') or '')
    fields[#fields+1]='COUNT(*) OVER ('..tie..') AS copies'
    local message=#order>0 and 'Ambiguous hash observation sequence' or
      'Duplicate hash key. Supply a unique lookup or a verified observation order'
    joins[i]='LEFT JOIN (SELECT * FROM (SELECT '..table.concat(fields,', ')..
      ' FROM '..table_name(d,h.source)..' AS lookup_src) AS ranked_lookup'..
      " WHERE IF(copies > 1, RAISE_ERROR('"..message.."'), ordinal = 1)) AS "..alias..
      ' ON '..table.concat(conditions,' AND ')
  end
  return '(SELECT '..table.concat(select,', ')..' FROM '..source..' AS driving\n'..table.concat(joins,'\n')..')'
end
return M
