CC = gcc
CFLAGS = -fpic -Wall -Werror -pthread
SHARED_LIB_FLAGS = -shared

# Library target
libcrawler.so: *.c ../os-crawler-framework/api.h
	$(CC) $(CFLAGS) $(SHARED_LIB_FLAGS) -o libcrawler.so *.c

# Test program (links with our library)
crawl: ../os-crawler-framework/driver.c libcrawler.so
	$(CC) $(CFLAGS) -L. -o crawl ../os-crawler-framework/driver.c -lcrawler 

# Clean up
clean:
	rm -f *.o *.so crawl

# Set library path for running test (may not be necessary on your system)
run-crawl: crawl
	LD_LIBRARY_PATH=. ./crawl ../examples/link-cycle

.PHONY: clean run-crawl
