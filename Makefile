# Makefile - Üretici-Tüketici Sistemi ve Kilitlenme Analizörü
#
#   make              : derler, ./producer_consumer oluşturur
#   make run          : config/default.conf ile çalıştırır (CONFIG=... ile değiştirilebilir)
#   make experiments  : beş deneyi sırayla çalıştırır (~5 dakika), sonuçlar results/ altında
#   make extra        : beş deney + ek karşılaştırmalar (3b kurtarmasız, 3c ordered, 2 logsuz)
#   make test         : ayrıştırıcı testleri + kısa çalışma zamanı testleri (~50 s)
#   make clean        : derleme çıktılarını siler
#
# -pthread: hem derleme hem bağlama aşamasında POSIX Threads desteğini açar
# (-lpthread'den farkı: derleyicinin gerekli makroları da tanımlamasıdır).

# make'in yerleşik varsayılanı CC=cc'dir; kullanıcı CC vermediyse gcc kullan
ifeq ($(origin CC),default)
CC      := gcc
endif
CFLAGS  ?= -O2
CFLAGS  += -std=c11 -Wall -Wextra -pedantic -D_POSIX_C_SOURCE=200809L -pthread -Isrc
LDFLAGS += -pthread
LDLIBS  +=

TARGET  := producer_consumer
SRCS    := src/main.c src/producer.c src/consumer.c src/buffer.c src/sync.c \
           src/config_parser.c src/wait_graph.c src/deadlock_detector.c src/logger.c \
           src/metrics.c src/common/utils.c
OBJS    := $(SRCS:.c=.o)
DEPS    := $(OBJS:.o=.d)

CONFIG  ?= config/default.conf

.PHONY: all run experiments extra test clean distclean

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(LDFLAGS) -o $@ $(OBJS) $(LDLIBS)

# -MMD -MP: başlık dosyası değişince ilgili .c dosyalarının yeniden derlenmesi için
src/%.o: src/%.c
	$(CC) $(CFLAGS) -MMD -MP -c $< -o $@

-include $(DEPS)

run: $(TARGET)
	./$(TARGET) $(CONFIG)

experiments: $(TARGET)
	sh scripts/run_experiments.sh

extra: $(TARGET)
	sh scripts/run_experiments.sh ek

test: $(TARGET)
	@sh tests/run_parser_tests.sh ./$(TARGET)
	@sh tests/run_runtime_tests.sh ./$(TARGET)

clean:
	rm -f $(OBJS) $(DEPS) $(TARGET) $(TARGET).exe

distclean: clean
	rm -rf logs results
