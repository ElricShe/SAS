%macro ioa(dsetin=, dsetout=, vars=, code=, year=, month=,);

%if &dsetout = %then %let dsetout = &dsetin;
     
%let mer=;
%let xn=1;
  
%do %until ( %scan(&vars,&xn)= );
    %let token = %scan(&vars,&xn);
	%let mer=&mer , a.&token -b.&token as yd_&token , b.&token as lag_&token;
	%let xn=%EVAL(&xn + 1);
%end;


	proc delete data=&dsetout; run;
	
	proc sql;
	create table &dsetout as select a.* &mer from &dsetin as a 
	left join &dsetin as b on a.&year - 1=b.&year and a.&month =b.&month and a.&code =b.&code; quit;


%mend ioa;

data assets_ioa;
  x=1;
run;

data assets;
  input stkcd year month total_assets;
  datalines;
1 2019 12 1000
1 2020 12 1150
1 2021 12 1300
2 2019 12 500
2 2020 12 480
2 2021 12 600
;
run;

%ioa(dsetin=assets, dsetout=assets_ioa, vars=total_assets, code=stkcd, year=year, month=month);

proc print data=assets_ioa; run;
