CC      = gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=c99
LDLIBS  =
ifneq ($(OS),Windows_NT)
LDLIBS += -lpthread
endif

wordcount: wordcount.c mapreduce.c mapreduce.h
	$(CC) $(CFLAGS) -o $@ wordcount.c mapreduce.c $(LDLIBS)

run: wordcount
	./wordcount input.txt 4 2 output

clean:
	rm -rf wordcount wordcount.exe intermediate output
