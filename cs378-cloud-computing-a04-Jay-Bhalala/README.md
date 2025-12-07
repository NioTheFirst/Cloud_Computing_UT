# Please add your team members' names here. 

## Team members' names 

1. Student Name: Brian Zhang

   Student UT EID: bz5346

2. Student Name: Jay Bhalala

   Student UT EID: jpb4228

##  Course Name: CS378 - Cloud Computing 

##  Unique Numbers: 55135 (Jay), 55130 (Brian)

## Date Created: 09/24/25

# Project Report



Assignment 5 notes.
Having trouble getting YARN screenshots. Maybe the pom.xml has issues?

I did a pre-processing that filtered out the invalid lines. 
This is pushed at gs://brian-zhang-cs-378-in-class-ativity-2/prepared/filtered-taxi-data-sorted-large.csv.
Went from 33 GB to 1.4 GB. 
Much faster (30x speed)


Task2 is run with no normalization and initial m, b, learning rate as 0.001.
Takes > 1 Day without preprocessing, 36 min 35 sec with preprocessing.
Results in a5-task2/
Plot of task can be found in task2-plot/

Task3 is run with normalization. 
This is because it will exceed the UINT limit if not properly normalized (seconds is large).
m, b set to 0.001, be learning rate set to 0.01. 
We found that 0.001 is really slow and has trouble converging.
Takes > 1 Day without preprocessing, 48 min 17 secs with preprocessing.
Results in a5-task3/
Plot of task can be found in task3-plot/



TASK 1:

01	116055

02	89526

03	69277

04	54444

05	42140

06	36306

07	67436

08	108479

09	127918

10	130800

11	127126

12	131993

13	139394

14	140292

15	147635

16	145712

17	127443

18	149571

19	174809

20	179546

21	168344

22	167194

23	160924

24	142821


TASK 2:
00AC8ED3B4327BDD4EBBEBCB2BA10A00	1.0
FF96A951C04FBCEDE5BCB473CF5CBDBF	1.0
FE757A29F1129533CD6D4A0EC6034106	1.0
0219EB9A4C74AAA118104359E5A5914C	1.0
00DC83118CA675B9A2876C35E3398AF5	1.0


TASK 3:
B7A16B1C396F4A5113257DDEB043D953	100.70313666440296
472B37C89278EE64C32722ECF5001D51	110.23137101878922
EB549FD037CCC77B2744A49AACC2400F	118.12572300274472
F0313DAD279048594EC1E2E0E7A1C143	134.79066118591496
3DCFC9097488D3F93982ED4A899C6E24	163.45738648984613
6B02E347CE42305A08BEE1724528125F	195.64651081398733
CCFD66253DC5FD46AA7B70B9AA5C44AC	244.35855330883845
CEA2992D79D935F5AD950AF740A06D68	294.0591166838388
A6FEF39DB6A3DE3893DAABB98E46C8DC	322.8591715912122
A9236AB56BD652C8450897CECC80C433	372.44130806610514

Explanation of approach:
We aggregated the totals for each taxi of the sums of the distances from field 5 and the minutes from field 4 divided by 60. We then calculated each taxi’s average miles per minute (after cleaning up) and maintained a mapper-side min-heap of the top 10 for each mapper which the reducer then merged to make the final top-10 at the end.


HADOOP SCREENSHOTS:
![1](1.png)
![2](2.png)
![3](3.png)

OTHER SCREENSHOTS:
![Bucket Details](bucket.png)
![Cluster Setup](cluster_config.png)
![Jobs Proof](jobs.png)


# Project Template

# Running on Laptop     ####

Prerequisite:

- Maven 3

- JDK 1.6 or higher

- (If working with eclipse) Eclipse with m2eclipse plugin installed


The java main class is:

edu.cs.utexas.HadoopEx.WordCount 

Input file:  Book-Tiny.txt  

Specify your own Output directory like 

# Running:




## Create a JAR Using Maven 

To compile the project and create a single jar file with all dependencies: 
	
```	mvn clean package ```



## Run your application
Inside your shell with Hadoop

Running as Java Application:

task 1:
java -jar target/task1-jar-with-dependencies.jar taxi-data-sorted-small.csv  output_task1

task 2:
java -jar target/task2-jar-with-dependencies.jar taxi-data-sorted-small.csv output_task2

task 3:
java -jar target/task3-jar-with-dependencies.jar taxi-data-sorted-small.csv output_task3

Or has hadoop application

```hadoop jar your-hadoop-application.jar edu.cs.utexas.HadoopEx.WordCount arg0 arg1 ... ```



## Create a single JAR File from eclipse



Create a single gar file with eclipse 

*  File export -> export  -> export as binary ->  "Extract generated libraries into generated JAR"
