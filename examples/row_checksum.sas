/*
MIT License

Copyright (c) 2026 Abhishek Ulayil

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/

/* Input ORDERS has CODE and CITY up to 20 bytes each, and numeric AMOUNT.
   Double quotes inside a quoted field double in size. Allow two outer quotes. */
%macro text_field(x, out);
  if missing(&x) then &out = '<NULL>';
  else if strip(&x) = '<NULL>' or index(&x, '|') or index(&x, '"')
       or index(&x, byte(10)) or index(&x, byte(13)) then &out = quote(strip(&x));
  else &out = strip(&x);
%mend;

data reconciled;
  set orders;
  length code_key city_key $42 amount_key $16;
  %text_field(code, code_key)
  %text_field(city, city_key)
  if missing(amount) then amount_key = '<NULL>';
  else amount_key = put(amount, hex16.);
  checksum = put(sha256(catx('|', code_key, city_key, amount_key)), $hex64.);
  drop code_key city_key amount_key;
run;
