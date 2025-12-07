#!/usr/bin/env python
# coding: utf-8

import sys
import re
import numpy as np

from numpy import dot
from numpy.linalg import norm
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Wikipedia kNN Classifier").config("spark.driver.memory", "4g") .getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")


# Set the file paths on your local machine
# Change this line later on your python script when you want to run this on the CLOUD (GC or AWS)
# Change this to your path
# Better change this to your program arguments.
wikiPagesFile="./WikipediaPagesOneDocPerLine1000LinesSmall.txt"
wikiCategoryFile="./wiki-categorylinks-small.csv"


# Read two files into RDDs
wikiCategoryLinks=sc.textFile(wikiCategoryFile)

wikiCats=wikiCategoryLinks.map(lambda x: x.split(",")).map(lambda x: (x[0].replace('"', ''), x[1].replace('"', '') ))

# Now the wikipages
wikiPages = sc.textFile(wikiPagesFile)

# Just look at what you have in memory
# wikiCategoryLinks.take(2)
# wikiCats.take(1)


df = spark.read.csv(wikiPagesFile)

# Uncomment this line if you want to take look inside the file.
# df.take(1)
# wikiPages.take(1)



# Assumption: Each document is stored in one line of the text file
# We need this count later ...
numberOfDocs = wikiPages.count()

print(numberOfDocs)
# Each entry in validLines will be a line from the text file
validLines = wikiPages.filter(lambda x : 'id' in x and 'url=' in x)

# Now, we transform it into a set of (docID, text) pairs
keyAndText = validLines.map(lambda x : (x[x.index('id="') + 4 : x.index('" url=')], x[x.index('">') + 2:][:-6]))

# keyAndText.take(1)


# this function builds an array for us
def buildArray(listOfIndices):
    arr = np.bincount(np.fromiter(listOfIndices, dtype=np.int32), minlength=20000).astype(float)
    s = arr.sum()
    return arr if s == 0 else (arr / s)



# Now, we transform it into a set of (docID, text) pairs
# keyAndText = validLines.map(lambda x : (x[x.index('id="') + 4 : x.index('" url=')], x[x.index('">') + 2:][:-6]))

# Now, we split the text in each (docID, text) pair into a list of words
# After this step, we have a data set with
# (docID, ["word1", "word2", "word3", ...])
# We use a regular expression here to make
# sure that the program does not break down on some of the documents

regex = re.compile('[^a-zA-Z]')

# remove all non letter characters
keyAndListOfWords = keyAndText.map(lambda x : (str(x[0]), regex.sub(' ', x[1]).lower().split()))
# better solution here is to use NLTK tokenizer

# Now get the top 20,000 words... first change (docID, ["word1", "word2", "word3", ...])
# to ("word1", 1) ("word2", 1)...
allWords = keyAndListOfWords.flatMap(lambda x: ((word, 1) for word in x[1]))

# Now, count all of the words, giving us ("word1", 1433), ("word2", 3423423), etc.
allCounts = allWords.reduceByKey(lambda x, y: x + y)

# Get the top 20,000 words in a local array in a sorted format based on frequency
# If you want to run it on your laptio, it may a longer time for top 20k words.
topWords = allCounts.top(20000, key=lambda x: x[1])

#
print("Top Words in Corpus:", allCounts.top(10, key=lambda x: x[1]))

# We'll create a RDD that has a set of (word, dictNum) pairs
# start by creating an RDD that has the number 0 through 20000
# 20000 is the number of words that will be in our dictionary
topWordsK = sc.parallelize(range(20000))

# Now, we transform (0), (1), (2), ... to ("MostCommonWord", 1)
# ("NextMostCommon", 2), ...
# the number will be the spot in the dictionary used to tell us
# where the word is located
dictionary = topWordsK.map (lambda x : (topWords[x][0], x))


print("Word Postions in our Feature Matrix. Last 20 words in 20k positions: ", dictionary.top(20, lambda x : x[1]))



################### TASK 2  ##################

# Next, we get a RDD that has, for each (docID, ["word1", "word2", "word3", ...]),
# ("word1", docID), ("word2", docId), ...

allWordsWithDocID = keyAndListOfWords.flatMap(lambda x: ((j, x[0]) for j in x[1]))


# Now join and link them, to get a set of ("word1", (dictionaryPos, docID)) pairs
allDictionaryWords = dictionary.join(allWordsWithDocID)

# Now, we drop the actual word itself to get a set of (docID, dictionaryPos) pairs
justDocAndPos = allDictionaryWords.map(lambda x: (x[1][1], x[1][0]))


# Now get a set of (docID, [dictionaryPos1, dictionaryPos2, dictionaryPos3...]) pairs
allDictionaryWordsInEachDoc = justDocAndPos.groupByKey()


# The following line this gets us a set of
# (docID,  [dictionaryPos1, dictionaryPos2, dictionaryPos3...]) pairs
# and converts the dictionary positions to a bag-of-words numpy array...
allDocsAsNumpyArrays = allDictionaryWordsInEachDoc.map(lambda x: (x[0], buildArray(x[1])))

print(allDocsAsNumpyArrays.take(3))



# Now, create a version of allDocsAsNumpyArrays where, in the array,
# every entry is either zero or one.
# A zero means that the word does not occur,
# and a one means that it does.

zeroOrOne = allDocsAsNumpyArrays.map(lambda x: (x[0], np.where(x[1] > 0, 1, 0)))

# Now, add up all of those arrays into a single array, where the
# i^th entry tells us how many
# individual documents the i^th word in the dictionary appeared in
dfArray = zeroOrOne.reduce(lambda x1, x2: ("", np.add(x1[1], x2[1])))[1]

# Create an array of 20,000 entries, each entry with the value numberOfDocs (number of docs)
multiplier = np.full(20000, numberOfDocs)

# Get the version of dfArray where the i^th entry is the inverse-document frequency for the
# i^th word in the corpus
idfArray = np.log(np.divide(np.full(20000, numberOfDocs), dfArray))

# Finally, convert all of the tf vectors in allDocsAsNumpyArrays to tf * idf vectors
allDocsAsNumpyArraysTFidf = allDocsAsNumpyArrays.map(lambda x: (x[0], np.multiply(x[1], idfArray)))

allDocsAsNumpyArraysTFidf.take(2)

# use the buildArray function to build the feature array
# allDocsAsNumpyArrays = allDictionaryWordsInEachDoc.map(lambda x: (x[0], buildArray(x[1])))


# print(allDocsAsNumpyArraysTFidf.take(2))
print("allDocsAsNumpyArraysTFidf.take(2):", allDocsAsNumpyArraysTFidf.take(2))


wikiCats.take(1)



# Now, we join it with categories, and map it after join so that we have only the wikipageID
# This joun can take time on your laptop.
# You can do the join once and generate a new wikiCats data and store it. Our WikiCategories includes all categories
# of wikipedia.

# Try to avoid this join operation.
# Find out a way that you can implement it without this join operation
# If you can not avoid it, then try to optimize your join. It is a join on two huge datasets with different sizes.
# featuresRDD = wikiCats.join(allDocsAsNumpyArraysTFidf).map(lambda x: (x[1][0], x[1][1]))
featuresRDD = allDocsAsNumpyArraysTFidf
docToCategory = wikiCats

# # Cache this important data because we need to run kNN on this data set.
# featuresRDD.cache()
# featuresRDD.take(10)


# # Let us count and see how large is this data set.
# featuresRDD.count()


def getPrediction (textInput, k):
    # Create an RDD out of the textIput
    myDoc = sc.parallelize ([('', textInput)])

    # Flat map the text to (word, 1) pair for each word in the doc
    wordsInThatDoc = myDoc.flatMap (lambda x : ((j, 1) for j in regex.sub(' ', x[1]).lower().split()))

    # This will give us a set of (word, (dictionaryPos, 1)) pairs
    allDictionaryWordsInThatDoc = dictionary.join (wordsInThatDoc).map (lambda x: (x[1][1], x[1][0])).groupByKey ()
    pairs = allDictionaryWordsInThatDoc.take(1)
    if not pairs:
        return []

    # Get tf array for the input string
    myArray = buildArray(pairs[0][1])

    # Get the tf * idf array for the input string
    myArray = np.multiply (myArray, idfArray)

    # Get the distance from the input text string to all database documents, using cosine similarity (np.dot() )
    distances = featuresRDD.map (lambda x : (x[0], np.dot (x[1], myArray)))
    # distances = allDocsAsNumpyArraysTFidf.map (lambda x : (x[0], cousinSim (x[1],myArray)))
    # get the top k distances
    topK = distances.takeOrdered(k, key=lambda x: (-x[1], x[0]))
    topDocIDs = [docID for docID, _ in topK]
    topDocIDsRDD = sc.parallelize(topDocIDs).map(lambda x: (x, 1))
    categoriesInTopK = docToCategory.join(topDocIDsRDD).map(lambda x: (x[1][0], 1))

    # Count occurrences of each category
    categoryCounts = categoriesInTopK.reduceByKey(lambda x, y: x + y)

    # Return the top categories by count
    return categoryCounts.top(10, lambda x: x[1])


print(getPrediction('Sport Basketball Volleyball Soccer', 10))



print(getPrediction('What is the capital city of Australia?', 10))



print(getPrediction('How many goals Vancouver score last year?', 10))



# Congradulations, you have implemented a prediction system based on Wikipedia data.
# You can use this system to generate automated Tags or Categories for any kind of text
# that you put in your query.
# This data model can predict categories for any input text.

# task 3
from pyspark.sql.functions import col, count, avg, stddev, max as spark_max, expr
from pyspark.sql import Window

# Read the category links as a DataFrame
# wikiCategoryFile should point to your wiki-categorylinks CSV file
categoryDF = spark.read.csv(wikiCategoryFile, header=False, inferSchema=True)
categoryDF = categoryDF.selectExpr("_c0 as docID", "_c1 as category")

# Remove quotes from docID and category if present
categoryDF = categoryDF.withColumn("docID", expr("replace(docID, '\"', '')"))
categoryDF = categoryDF.withColumn("category", expr("replace(category, '\"', '')"))

print("\n=== TASK 3.1: Summary Statistics ===")
# Task 3.1 - Summary statistics about number of categories per page
categoriesPerPage = categoryDF.groupBy("docID").agg(count("category").alias("num_categories"))

# Get summary statistics
stats = categoriesPerPage.select(
    spark_max("num_categories").alias("max"),
    avg("num_categories").alias("average"),
    expr("percentile_approx(num_categories, 0.5)").alias("median"),
    stddev("num_categories").alias("std")
).collect()[0]

print(f"Max categories per page: {stats['max']}")
print(f"Average categories per page: {stats['average']}")
print(f"Median categories per page: {stats['median']}")
print(f"Std deviation: {stats['std']}")

print("\n=== TASK 3.2: Top 10 Most Used Categories ===")
# Task 3.2 - Top 10 most used wikipedia categories
top10Categories = categoryDF.groupBy("category") \
    .agg(count("docID").alias("count")) \
    .orderBy(col("count").desc()) \
    .limit(10)

print("Top 10 most used categories:")
top10Categories.show(10, truncate=False)

# Store the top 10 category names for Task 3.3
top10CategoryNames = [row['category'] for row in top10Categories.collect()]

print("\n=== TASK 3.3: Pages Using Top 10 Categories with Most Categories ===")
# Task 3.3 - Pages using top 10 categories that have the most total categories
# Filter to only pages that use at least one of the top 10 categories
pagesWithTop10 = categoryDF.filter(col("category").isin(top10CategoryNames))

# Count total categories per page (from original data)
pagesWithCategoryCounts = categoryDF.groupBy("docID") \
    .agg(count("category").alias("total_categories"))

# Get pages that use top 10 categories
distinctPagesInTop10 = pagesWithTop10.select("docID").distinct()

# Join to get only those pages with their category counts
resultPages = distinctPagesInTop10.join(pagesWithCategoryCounts, "docID")

# Get top 10 pages with most categories
top10PagesWithMostCategories = resultPages.orderBy(col("total_categories").desc()).limit(10)

print("Top 10 pages (using top-10 categories) with most total categories:")
top10PagesWithMostCategories.show(10, truncate=False)

# Optional: Show the actual categories for these pages
print("\nDetailed view with category names:")
detailedView = top10PagesWithMostCategories.join(categoryDF, "docID") \
    .select("docID", "total_categories", "category") \
    .orderBy(col("total_categories").desc())
detailedView.show(50, truncate=False)