CC      = gcc
CFLAGS  = -O2 -Wall -Wextra -std=c99
LDLIBS  =
ifneq ($(OS),Windows_NT)
LDLIBS += -lpthread
endif

longestpath: longestpath.c mapreduce.c mapreduce.h
	$(CC) $(CFLAGS) -o $@ longestpath.c mapreduce.c $(LDLIBS)

run: longestpath
	./longestpath -s 2 -r 1 data/laptop1.txt data/laptop2.txt

clean:
	rm -rf longestpath longestpath.exe intermediate output
