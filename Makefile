# MarketScale build (Linux / macOS / MSYS2). `make` builds everything into bin/.
CXX      ?= g++
CXXFLAGS ?= -O3 -std=c++17 -Wall -Wextra
OMPFLAGS ?= -fopenmp
LDLIBS   :=
ifeq ($(OS),Windows_NT)
  EXE    := .exe
  NETLIB := -lws2_32
else
  EXE    :=
  NETLIB := -pthread
endif
PROTO    := ../CCP_Part1_233532_233586_233606/CS426_New_Project_Prototype/marketscale_seq.cpp
HDRS     := src/son_core.hpp src/net.hpp

all: bin/marketscale_seq$(EXE) bin/marketscale_omp$(EXE) bin/marketscale_coord$(EXE) bin/marketscale_worker$(EXE)

bin:
	mkdir -p bin

# sequential baseline: same source, no -fopenmp (pragmas ignored)
bin/marketscale_seq$(EXE): src/marketscale.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) -Wno-unknown-pragmas $< -o $@

bin/marketscale_omp$(EXE): src/marketscale.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) $(OMPFLAGS) $< -o $@

bin/marketscale_coord$(EXE): src/coordinator.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) $(OMPFLAGS) $< -o $@ $(NETLIB)

bin/marketscale_worker$(EXE): src/worker.cpp $(HDRS) | bin
	$(CXX) $(CXXFLAGS) $(OMPFLAGS) $< -o $@ $(NETLIB)

# untouched Part 1 prototype, only used by the equivalence test
prototype: | bin
	$(CXX) -O3 -std=c++17 $(PROTO) -o bin/part1_prototype$(EXE)

test: all prototype
	python3 scripts/generate_sample_dataset.py --output data/s100k.csv --orders 100000 --seed 42
	python3 tests/test_correctness.py --bin bin --data data/s100k.csv --prototype bin/part1_prototype$(EXE) --report results/correctness_report.json

clean:
	rm -rf bin

.PHONY: all prototype test clean
