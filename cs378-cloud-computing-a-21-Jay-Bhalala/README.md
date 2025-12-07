# Please add your team members' names here. 

## Team members' names 

1. Student Name: Brian Zhang

   Student UT EID: bz5346

2. Student Name: Jay Bhalala

   Student UT EID: jpb4228

##  Course Name: CS378 - Cloud Computing 

##  Unique Number: 55135 (Jay), 55130 (Brian)
    
##  Date Created: 09/08/25

# Project Report

TASK 1:

5 erroneous lines in large file:
[invalid] 43196CC25BD2C797F99B13A127D20532,228E5F5E14DBA5ABF2B5DA36E707D09B,2013-01-03 14:09:36,2013-01-03 14:11:04,87,3.10,-73.975685,40.737000,-73.975685,40.737000,CRD,500.00,0.00,0.00,150.00,0.00,650.00
[invalid] 43196CC25BD2C797F99B13A127D20532,228E5F5E14DBA5ABF2B5DA36E707D09B,2013-01-03 14:31:28,2013-01-03 14:32:26,58,3.10,-73.973717,40.724361,-73.973717,40.724358,CRD,500.00,0.00,0.00,150.00,0.00,650.00
[invalid] C0FD38C1A720AA5C05707BA6D4DFB567,4297F44B13955235245B2497399D7A93,2013-01-05 07:13:08,2013-01-05 07:15:11,123,0.00,-73.934059,40.752232,-73.934059,40.752232,CSH,500.00,0.00,0.00,0.00,8.25,508.25
[invalid] 9F9D5320459485DB068306B6D34728AF,3D5D4178C310C4F40B8440AB69DFEAD3,2013-01-06 09:03:24,2013-01-06 09:04:44,79,0.00,-74.043732,40.729904,-74.043739,40.729931,CRD,385.00,0.00,0.00,115.50,0.00,500.50
[commas] ,,,,XXXXXXXXX,

(none found in small file)

TASK 2:

(CFCD208495D565EF66E7DFF9F98764DA, 774, 214192.17)
(847349F8845A667D9AC7CDEDD1C873CB, 4, 122130.49)
(3AAB94CA53FE93A64811F65690654649, 2, 114854.07)
(D85749E8852FCC66A990E40605607B2F, 2, 111606.71)
(51C1BE97280A80EBFA8DAD34E1956CF6, 1, 109200.08)
(AB6F028ECDB62E44BE3ACEDE4E935ED6, 1, 108000.93)
(3D757E111C78F5CAC83D44A92885D490, 3, 107169.68)
(F153D0336BF48F93EC3913548164DDBD, 1, 106040.56)
(23F5E8FB4BC7E65E825E8484A596C45C, 3, 105796.14)
(D5195813586DB8BC7CB695315339FD1D, 1, 104173.38)

lines=86592551 good=86592185 bad=366 drivers=38631 workers=2

TASK 3:

![screenshot of the google compute engine that shows the IP address of our machine](vm-setup.png)

Screenshots that show the execution of Client-Server communication and data exchange:
![Client side](client-side.png)
![Server side](server-side.png)
![Final results](final-results.png)
![Proof of multi-threaded](proof-multi-threaded.png)

# Project Template

This is a Java Maven Project Template


# How to compile the project

We use Apache Maven to compile and run this project. 

You need to install Apache Maven (https://maven.apache.org/)  on your system. 

Type on the command line: 

```bash
mvn clean compile
```

# How to create a binary runnable package 


```bash
mvn clean compile assembly:single
```


# How to run the Server 

```bash
mvn clean  compile  exec:java@server -Dexec.args="33333"
```



# How to run the Client

```bash
mvn clean  compile  exec:java@client  -Dexec.args="2000000 localhost 33333"
```

Change the localhost with the local ip address of your cloud machine. 


Data batch size is: 2000000

You can modify the batch size based on available memory.


If you run this over SSH and it takes a lots of time you can run it in background using the following command

```bash
nohub mvn clean  compile  exec:java@client  -Dexec.args="2000000 localhost 33333"  & 
```

We recommend the above command for running the Main Java executable. 







