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

data work.temporal_results;
  before = '31DEC1959:23:59:59.750'dt;
  epoch_date = '01JAN1960'd;
  clock_time = '12:34:56.125't;
  day_before = datepart(before);
  fraction = timepart(before);
  leap = mdy(2,29,2024);
  invalid = mdy(2,29,2023);
  rolled = dhms(epoch_date, -1, 0, 0.5);
  yr = year(leap);
  mon = month(leap);
  dy = day(leap);
  hrs = hour(clock_time);
  pre_epoch_hour = hour(before);
  mins = minute(clock_time);
  sec = second(clock_time);
  hms_value = hms(12,34,56.125);
  month_same = intnx('month','31JAN2024'd,1,'same');
  quarter_end = intnx('qtr','01JAN2024'd,0,'end');
  sunday = intnx('week','06JAN2024'd,0);
  week_count = intck('week','06JAN2024'd,'07JAN2024'd);
  month_discrete = intck('month','31JAN2024'd,'28FEB2024'd);
  month_continuous = intck('month','31JAN2024'd,'28FEB2024'd,'c');
  reverse_continuous = intck('month','01MAR2024'd,'29FEB2024'd,'c');
  dt_mid = intnx('dtday','01JAN1960:09:00:00'dt,0,'m');
  start_date = '31JAN2024'd;
  end_date = '28FEB2024'd;
  increment = 1;
  dynamic_next = intnx('month',start_date,increment,'same');
  dynamic_count = intck('month',start_date,end_date,'continuous');
  dynamic_missing = intnx('month',start_date,0.5);
  due = '01JAN1960'd + 3;
  clock_now = time();
  today_date = today();
  now_stamp = datetime();
  format leap date9. before datetime26.6 clock_time time12.;
run;
