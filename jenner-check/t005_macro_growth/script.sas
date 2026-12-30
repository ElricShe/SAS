%macro growth(dsetin=, dsetout=,vars=, code=, month_id=,);

%let mer1=;
%let mer2=;
%let xn=1;
  
%do %until ( %scan(&vars,&xn)= );
    %let token = %scan(&vars,&xn);
	%let mer1=&mer1 ,((a.&token-b.&token)/(abs(b.&token )+1))  as g_&token;
	%let xn=%EVAL(&xn + 1);
%end;

	proc sql;
	create table &dsetout as select a.* &mer1 from &dsetin as a left join 
	&dsetin as b on a.&code =b.&code and a.&month_id -12=b.&month_id; quit;


%mend growth;

data panel;
  input stkcd month_id sales;
  datalines;
1 1 100
1 13 120
1 25 150
2 1 50
2 13 45
2 25 60
;
run;

%growth(dsetin=panel, dsetout=panel_g, vars=sales, code=stkcd, month_id=month_id);

proc print data=panel_g; run;
