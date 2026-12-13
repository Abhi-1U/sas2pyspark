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

--- Compare SAS-style dataset descriptors, independently of SQL storage types.
local M = {}

local function sorted_keys(values)
  local keys = {}
  for key in pairs(values) do keys[#keys + 1] = key end
  table.sort(keys)
  return keys
end

local function dataset_key(name)
  if name:find('%z') or not name:match('%S') then return nil end
  if not name:find('.', 1, true) then return 'work.' .. name:lower() end
  local library, member = name:match('^([^.]+)%.([^.]+)$')
  if library and library:match('%S') and member:match('%S') then return name:lower() end
end

local function normalize(schema, role, report)
  local datasets, normalized = {}, {}
  for name, columns in pairs(schema) do
    if type(name) == 'string' then datasets[name] = columns
    else report('SCHEMA-DESCRIPTOR', role .. ' dataset names must be strings') end
  end
  for _, name in ipairs(sorted_keys(datasets)) do
    local key, columns = dataset_key(name), datasets[name]
    local function invalid(message)
      report('SCHEMA-DESCRIPTOR', role .. ' ' .. name .. ': ' .. message, key)
    end
    if not key or normalized[key] then
      invalid('invalid or duplicate dataset name')
    elseif type(columns) ~= 'table' or #columns == 0 then
      invalid('expected a nonempty ordered column list')
    else
      local count, dense = 0, true
      for index in pairs(columns) do
        if type(index) ~= 'number' or index % 1 ~= 0 or index < 1 or index > #columns then dense = false end
        count = count + 1
      end
      if not dense or count ~= #columns then
        invalid('expected consecutive column positions')
      else
        local seen, fields = {}, {}
        for position, field in ipairs(columns) do
          local column = type(field) == 'table' and field.name
          if type(column) ~= 'string' or not column:match('%S') or column:find('%z') or seen[column:lower()] then
            invalid('invalid or duplicate column name at position ' .. position)
          else
            seen[column:lower()] = true
            local kind, length = field.type, field.length
            if field.varnum ~= nil and field.varnum ~= position then
              invalid(('VARNUM for %s must be %d, found %s'):format(column, position, tostring(field.varnum)))
            elseif kind ~= 'numeric' and kind ~= 'character' and (kind ~= 'boolean' or role == 'Expected') then
              invalid('unknown SAS storage type for ' .. column)
            elseif (length == nil and kind == 'character') or
                (length ~= nil and (type(length) ~= 'number' or length < 1 or length % 1 ~= 0)) then
              invalid('invalid storage length for ' .. column)
            else
              fields[position] = {name=column, type=kind, length=length or (kind == 'numeric' and 8 or nil)}
            end
          end
        end
        normalized[key] = fields
      end
    end
  end
  return normalized
end

function M.verify(actual, expected, spans)
  assert(type(actual) == 'table' and type(expected) == 'table', 'verify_schema requires two descriptor maps')
  local diagnostics = {}
  local function report(code, message, key)
    diagnostics[#diagnostics + 1] = {code=code, severity='error', message=message,
      span=spans and spans[key], notes={}, hints={}}
  end
  actual = normalize(actual, 'Actual', report)
  expected = normalize(expected, 'Expected', report)
  if #diagnostics > 0 then return false, diagnostics end

  for _, key in ipairs(sorted_keys(expected)) do
    local wanted, found = expected[key], actual[key]
    if not found then
      report('SCHEMA-MISSING-TABLE', 'Missing output dataset ' .. key, key)
    else
      if #wanted ~= #found then
        report('SCHEMA-COLUMN-COUNT', ('%s has %d columns, expected %d'):format(key, #found, #wanted), key)
      end
      for position = 1, math.min(#wanted, #found) do
        local want, got = wanted[position], found[position]
        local location = ('%s column %d'):format(key, position)
        if want.name ~= got.name then
          report('SCHEMA-COLUMN-NAME', ('%s is %q, expected %q'):format(location, got.name, want.name), key)
        else
          location = location .. ' (' .. got.name .. ')'
          if want.type ~= got.type then
            report('SCHEMA-COLUMN-TYPE', ('%s is %s, expected %s'):format(location, got.type, want.type), key)
          elseif want.length ~= got.length then
            report('SCHEMA-COLUMN-LENGTH', ('%s has length %s, expected %s'):format(
              location, tostring(got.length), tostring(want.length)), key)
          end
        end
      end
    end
  end
  for _, key in ipairs(sorted_keys(actual)) do
    if not expected[key] then
      report('SCHEMA-UNEXPECTED-TABLE', 'Unexpected output dataset ' .. key, key)
    end
  end
  return #diagnostics == 0, diagnostics
end

return M
