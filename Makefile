CC := gcc

# -Werror diğer sistemlerde derlemeyi kırmasın diye eklenmedi
BASE_CFLAGS := -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -pthread -Isrc

CFLAGS      := $(BASE_CFLAGS) -O2 -g
TSAN_CFLAGS := $(BASE_CFLAGS) -O1 -g -fno-omit-frame-pointer -fsanitize=thread

LDFLAGS      := -pthread
TSAN_LDFLAGS := -fsanitize=thread -pthread

TARGET      := os_sim
TSAN_TARGET := os_sim_tsan

SRCS := \
	src/main.c \
	src/config.c \
	src/buffer.c \
	src/producer.c \
	src/consumer.c \
	src/deadlock.c \
	src/logger.c \
	src/common/utils.c

OBJ_DIR      := build/obj
TSAN_OBJ_DIR := build/obj_tsan

OBJS      := $(patsubst src/%.c,$(OBJ_DIR)/%.o,$(SRCS))
TSAN_OBJS := $(patsubst src/%.c,$(TSAN_OBJ_DIR)/%.o,$(SRCS))

.PHONY: all tsan clean

all: $(TARGET)

tsan: $(TSAN_TARGET)

$(TARGET): $(OBJS)
	$(CC) $(OBJS) -o $@ $(LDFLAGS)

$(TSAN_TARGET): $(TSAN_OBJS)
	$(CC) $(TSAN_OBJS) -o $@ $(TSAN_LDFLAGS)

$(OBJ_DIR)/%.o: src/%.c
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) -c $< -o $@

$(TSAN_OBJ_DIR)/%.o: src/%.c
	@mkdir -p $(dir $@)
	$(CC) $(TSAN_CFLAGS) -c $< -o $@

clean:
	rm -rf build $(TARGET) $(TSAN_TARGET)
