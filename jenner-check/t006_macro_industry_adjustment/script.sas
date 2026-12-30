%macro industry_adjustment(dsetin=, dsetout=, vars=, week=,class=,);

%if &dsetout = %then %let dsetout = &dsetin;
     
%let mer1=;
%let mer2=;
%let mer3=;
%let mid=;
%let se=;
%let xn=1;
  
%do %until ( %scan(&vars,&xn)= );
    %let token = %scan(&vars,&xn);
    %let mid=&mid mid_&token;
    %let se=&se se_&token;
	%let mer1=&mer1 , a.&token -b.mid_&token as i1_&token;
	%let mer2=&mer2 , (a.&token -b.mid_&token)/b.se_&token as i2_&token;
	%let mer3=&mer3 , a.&token/b.mid_&token as i3_&token;
	%let xn=%EVAL(&xn + 1);
%end;

%let xn=%eval(&xn-1);
%let mer=&mer1 &mer2 &mer3;

proc sort data=&dsetin;by &week &class;quit;
proc means data=&dsetin noprint;
	var &vars;
	by &week &class;
	output out=stat
	median(&vars)=&mid
	std(&vars)=&se;
run;


	proc delete data=temp; run;	
	proc sql;
	create table temp as select a.* &mer from &dsetin as a 
	left join stat as b on a.&week=b.&week and a.&class=b.&class; quit;
  data &dsetout;
    set temp;
   run;

%mend industry_adjustment;

data temp;
  x=1;
run;

data stocks;
  input stkcd week ind $ pe;
  datalines;
1 1 A 10
2 1 A 14
3 1 A 18
4 1 B 8
5 1 B 12
6 1 B 20
1 2 A 11
2 2 A 15
3 2 A 19
4 2 B 9
5 2 B 13
6 2 B 22
;
run;

%industry_adjustment(dsetin=stocks, dsetout=stocks_adj, vars=pe, week=week, class=ind);

proc print data=stocks_adj; run;
