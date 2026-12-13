/* Persistent kernel-log follower.
 *
 * Spawned by the dfroot UMH shell at ko-init time (root, SELinux
 * permissive). Reads /dev/kmsg message-by-message and appends each one to
 * the public Download dir with a per-message fsync: whatever the kernel
 * prints reaches the disk within milliseconds and survives even a watchdog
 * hard reset, which takes the whole page cache (and pstore) with it.
 *
 * pstore is structurally absent on this device, so this daemon is the only
 * witness of the lead-up to a wedge/panic. The final panic() print itself
 * lands after userspace is frozen and is intentionally out of scope - the
 * last fsynced line marks the entry point of the hang.
 *
 * Mutex /dev/dfkmsg (tmpfs, dies with the boot): one follower per boot,
 * across any number of runs.
 *
 * Growth limits: after root succeeds this daemon would otherwise follow
 * dmesg forever and the log file would grow unbounded. Two caps, whichever
 * hits first ends the session: a file-size cap (existing content larger
 * than the cap is rotated away at startup) and a wall-clock lifetime. */
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define KMSG        "/dev/kmsg"
#define MUTEX       "/dev/dfkmsg"
#define OUT_DIR     "/data/media/0/Download/DirtyFrag"
#define OUT         OUT_DIR "/dmesg_live.txt"
#define SIZE_CAP    (4 * 1024 * 1024)   /* 4 MiB: several full boot logs */
#define LIFETIME_S  1800                /* 30 min per boot is plenty */

static long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int main(void)
{
    int mfd = open(MUTEX, O_CREAT | O_EXCL | O_WRONLY, 0644);
    if (mfd < 0) return 0;          /* a follower is already running */
    write(mfd, "1", 1);
    close(mfd);

    mkdir(OUT_DIR, 0755);           /* UMH shell normally did this already */

    int k = open(KMSG, O_RDONLY | O_NONBLOCK);
    if (k < 0) return 0;
    /* Start at the END of the ring: only what happens from now on. */
    lseek(k, 0, SEEK_END);

    /* Size accounting starts from the file as it exists: if an old log is
     * already over the cap, rotate it away and start fresh. */
    struct stat st;
    long size = (stat(OUT, &st) == 0) ? (long)st.st_size : 0;
    if (size > SIZE_CAP) {
        char old[512];
        snprintf(old, sizeof(old), "%s.1", OUT);
        rename(OUT, old);           /* best effort; ignore failures */
        size = 0;
    }

    int o = open(OUT, O_WRONLY | O_CREAT | O_APPEND, 0666);
    if (o < 0) return 0;

    long t0 = now_ms();
    long last_fsync = t0;
    int err_streak = 0;
    /* +1: room for the newline appended below. Records larger than the
     * buffer make read() fail with EINVAL without advancing the reader
     * sequence, so keep this comfortably above the printk record size. */
    char buf[8192 + 1];
    struct pollfd p = { .fd = k, .events = POLLIN };
    for (;;) {
        if (now_ms() - t0 > (long)LIFETIME_S * 1000) {
            const char *bye = "kmsglog: lifetime cap reached, stopping\n";
            ssize_t w = write(o, bye, strlen(bye));
            (void)w;
            fsync(o);
            break;
        }
        int r = poll(&p, 1, 50);    /* 50ms idle sleep, ms-level wakeups */
        if (r <= 0) continue;
        /* POLLERR is how /dev/kmsg reports a lapped reader. It is
         * level-triggered: ignoring revents and retrying read() at once
         * spins a core in syscalls. Drop the backlog and back off. */
        if (p.revents & (POLLERR | POLLHUP | POLLNVAL)) {
            lseek(k, 0, SEEK_END);
            usleep(100 * 1000);
            continue;
        }
        if (!(p.revents & POLLIN)) continue;
        for (;;) {
            ssize_t n = read(k, buf, sizeof(buf) - 1);
            if (n > 0) {
                err_streak = 0;
                if (buf[n - 1] != '\n') { buf[n] = '\n'; n++; }
                ssize_t off = 0;
                while (off < n) {
                    ssize_t w = write(o, buf + off, n - off);
                    if (w < 0 && errno == EINTR) continue;
                    if (w <= 0) break;
                    off += w;
                }
                if (off < n) {      /* output broken: stop, don't spin */
                    unlink(MUTEX);
                    return 0;
                }
                /* fsync per drain batch, not per message: under a log
                 * flood per-message fsync to emulated storage is what
                 * makes the reader lag and get lapped in the first place. */
                long now = now_ms();
                if (now - last_fsync >= 100) {
                    fsync(o);
                    last_fsync = now;
                }
                size += n;
                if (size >= SIZE_CAP) {
                    const char *bye =
                        "kmsglog: size cap reached, stopping\n";
                    ssize_t w = write(o, bye, strlen(bye));
                    (void)w;
                    fsync(o);
                    unlink(MUTEX);  /* let a later run re-arm a follower */
                    return 0;
                }
                continue;
            }
            if (n < 0 && errno == EPIPE) {
                /* Ring overwrote unread records. Skip to the end instead
                 * of replaying the backlog, then back off briefly. */
                const char *note = "kmsglog: reader lapped, skipped backlog\n";
                ssize_t w = write(o, note, strlen(note));
                (void)w;
                size += (long)strlen(note);
                lseek(k, 0, SEEK_END);
                usleep(100 * 1000);
                break;
            }
            if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
                errno != EINTR) {
                /* Any other persistent read error must not spin either. */
                if (++err_streak > 10) {
                    unlink(MUTEX);
                    return 0;
                }
                usleep(100 * 1000);
            }
            break;                  /* EAGAIN - drained */
        }
        fsync(o);                   /* batch is on disk before we sleep */
        last_fsync = now_ms();
    }
    unlink(MUTEX);                  /* let a later run re-arm a follower */
    return 0;
}
