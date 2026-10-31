// SPDX-License-Identifier: GPL-2.0 OR BSD-2-Clause
//
// Kernel helpers used here are GPL-only, so this object is GPL-compatible.
// The Go agent that loads it remains Apache-2.0.

#include <linux/types.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_tracing.h>

/* linux/bpf.h values. Kept local so the object does not include that header. */
#define BPF_MAP_TYPE_HASH 1
#define BPF_MAP_TYPE_ARRAY 2
#define BPF_MAP_TYPE_LRU_HASH 9
#define BPF_MAP_TYPE_RINGBUF 27
#define BPF_ANY 0

#define AF_INET 2
#define AF_INET6 10

#define EVT_EXEC 1
#define EVT_EXIT 2
#define EVT_CONNECT 3
#define EVT_ACCEPT 4
#define EVT_NAT 5
#define EVT_CLOSE 6

#define MAX_ALLOW 256
#define MAX_INFLIGHT 1024
#define MAX_WATCHED 4096
#define RING_BYTES (256 * 1024)

struct tuple_key {
	__u8 saddr[16];
	__u8 daddr[16];
	__u16 sport;
	__u16 dport;
	__u8 family;
	__u8 pad[3];
} __attribute__((packed));

struct event {
	__u64 cgroup_id;
	__u32 pid;
	__u32 ppid;
	__u8 kind;
	__u8 pad[7];
	char comm[16];
	struct tuple_key local;
	struct tuple_key reply;
} __attribute__((packed));

_Static_assert(sizeof(struct tuple_key) == 40, "tuple_key size");
_Static_assert(sizeof(struct event) == 120, "event size");

struct sock_common {
	__be32 skc_daddr;
	__be32 skc_rcv_saddr;
	__be16 skc_dport;
	__u16 skc_num;
	unsigned short skc_family;
	struct in6_addr {
		union {
			__u8 u6_addr8[16];
		} in6_u;
	} skc_v6_daddr;
	struct in6_addr skc_v6_rcv_saddr;
} __attribute__((preserve_access_index));

struct sock {
	struct sock_common __sk_common;
} __attribute__((preserve_access_index));

struct task_struct {
	struct task_struct *real_parent;
	__s32 pid;
	__s32 tgid;
} __attribute__((preserve_access_index));

union nf_inet_addr {
	__u32 all[4];
	__be32 ip;
	__be32 ip6[4];
} __attribute__((preserve_access_index));

union nf_conntrack_man_proto {
	__be16 all;
	struct {
		__be16 port;
	} tcp;
} __attribute__((preserve_access_index));

struct nf_conntrack_man {
	union nf_inet_addr u3;
	union nf_conntrack_man_proto u;
	__u16 l3num;
} __attribute__((preserve_access_index));

struct nf_conntrack_tuple {
	struct nf_conntrack_man src;
	struct {
		union nf_inet_addr u3;
		union nf_conntrack_man_proto u;
		__u8 protonum;
		__u8 dir;
	} dst;
} __attribute__((preserve_access_index));

struct nf_conntrack_tuple_hash {
	struct nf_conntrack_tuple tuple;
} __attribute__((preserve_access_index));

struct nf_conn {
	struct nf_conntrack_tuple_hash tuplehash[2];
} __attribute__((preserve_access_index));

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, MAX_ALLOW);
	__type(key, __u64);
	__type(value, __u8);
} allowlist SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, MAX_INFLIGHT);
	__type(key, __u32);
	__type(value, __u8);
} inflight SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_LRU_HASH);
	__uint(max_entries, MAX_WATCHED);
	__type(key, struct tuple_key);
	__type(value, __u8);
} watched SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, RING_BYTES);
} events SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u64);
} drops SEC(".maps");

static __always_inline void count_drop(void)
{
	__u32 key = 0;
	__u64 *v = bpf_map_lookup_elem(&drops, &key);

	if (v)
		__sync_fetch_and_add(v, 1);
}

static __always_inline int allowed(__u64 cg)
{
	return bpf_map_lookup_elem(&allowlist, &cg) != 0;
}

static __always_inline void emit(struct event *src)
{
	struct event *e;

	e = bpf_ringbuf_reserve(&events, sizeof(*e), 0);
	if (!e) {
		count_drop();
		return;
	}
	__builtin_memcpy(e, src, sizeof(*e));
	bpf_ringbuf_submit(e, 0);
}

static __always_inline void fill_task(struct event *e, __u8 kind)
{
	struct task_struct *task;
	struct task_struct *parent;
	__u64 pidtgid;

	__builtin_memset(e, 0, sizeof(*e));
	e->kind = kind;
	e->cgroup_id = bpf_get_current_cgroup_id();
	pidtgid = bpf_get_current_pid_tgid();
	e->pid = pidtgid >> 32;
	bpf_get_current_comm(e->comm, sizeof(e->comm));
	task = (struct task_struct *)bpf_get_current_task();
	parent = BPF_CORE_READ(task, real_parent);
	if (parent)
		e->ppid = (__u32)BPF_CORE_READ(parent, tgid);
}

static __always_inline void read_sock(struct sock *sk, struct tuple_key *t)
{
	__u16 family;

	__builtin_memset(t, 0, sizeof(*t));
	if (!sk)
		return;
	family = BPF_CORE_READ(sk, __sk_common.skc_family);
	t->sport = BPF_CORE_READ(sk, __sk_common.skc_num);
	t->dport = __builtin_bswap16(BPF_CORE_READ(sk, __sk_common.skc_dport));
	if (family == AF_INET) {
		__be32 s = BPF_CORE_READ(sk, __sk_common.skc_rcv_saddr);
		__be32 d = BPF_CORE_READ(sk, __sk_common.skc_daddr);

		t->family = 4;
		__builtin_memcpy(t->saddr, &s, 4);
		__builtin_memcpy(t->daddr, &d, 4);
		return;
	}
	if (family == AF_INET6) {
		__u8 s6[16];
		__u8 d6[16];

		t->family = 6;
		BPF_CORE_READ_INTO(&s6, sk, __sk_common.skc_v6_rcv_saddr.in6_u.u6_addr8);
		BPF_CORE_READ_INTO(&d6, sk, __sk_common.skc_v6_daddr.in6_u.u6_addr8);
		__builtin_memcpy(t->saddr, s6, 16);
		__builtin_memcpy(t->daddr, d6, 16);
	}
}

static __always_inline void mark_inflight(void)
{
	__u64 cg = bpf_get_current_cgroup_id();
	__u32 tid;
	__u8 one = 1;

	if (!allowed(cg))
		return;
	tid = (__u32)bpf_get_current_pid_tgid();
	if (bpf_map_update_elem(&inflight, &tid, &one, BPF_ANY) != 0)
		count_drop();
}

static __always_inline void finish_connect(struct sock *sk, int ret)
{
	__u32 tid = (__u32)bpf_get_current_pid_tgid();
	__u64 cg;
	struct event e;
	__u8 one = 1;

	bpf_map_delete_elem(&inflight, &tid);
	if (ret != 0)
		return;
	cg = bpf_get_current_cgroup_id();
	if (!allowed(cg))
		return;
	__builtin_memset(&e, 0, sizeof(e));
	e.kind = EVT_CONNECT;
	e.cgroup_id = cg;
	e.pid = bpf_get_current_pid_tgid() >> 32;
	bpf_get_current_comm(e.comm, sizeof(e.comm));
	read_sock(sk, &e.local);
	if (bpf_map_update_elem(&watched, &e.local, &one, BPF_ANY) != 0)
		count_drop();
	emit(&e);
}

SEC("tracepoint/sched/sched_process_exec")
int sched_process_exec(void *ctx)
{
	struct event e;

	(void)ctx;
	if (!allowed(bpf_get_current_cgroup_id()))
		return 0;
	fill_task(&e, EVT_EXEC);
	emit(&e);
	return 0;
}

SEC("tracepoint/sched/sched_process_exit")
int sched_process_exit(void *ctx)
{
	struct event e;

	(void)ctx;
	if (!allowed(bpf_get_current_cgroup_id()))
		return 0;
	fill_task(&e, EVT_EXIT);
	emit(&e);
	return 0;
}

/* fentry marks the thread so nf_nat_setup_info, which runs inside connect,
 * can see that this flow belongs to an allowlisted cgroup. fexit is what
 * records the tuple: the source port is chosen inside the function.
 */
SEC("fentry/tcp_v4_connect")
int BPF_PROG(tcp_v4_connect_enter, struct sock *sk, struct sockaddr *uaddr, int addr_len)
{
	(void)sk;
	(void)uaddr;
	(void)addr_len;
	mark_inflight();
	return 0;
}

SEC("fexit/tcp_v4_connect")
int BPF_PROG(tcp_v4_connect_exit, struct sock *sk, struct sockaddr *uaddr, int addr_len, int ret)
{
	(void)uaddr;
	(void)addr_len;
	finish_connect(sk, ret);
	return 0;
}

SEC("fentry/tcp_v6_connect")
int BPF_PROG(tcp_v6_connect_enter, struct sock *sk, struct sockaddr *uaddr, int addr_len)
{
	(void)sk;
	(void)uaddr;
	(void)addr_len;
	mark_inflight();
	return 0;
}

SEC("fexit/tcp_v6_connect")
int BPF_PROG(tcp_v6_connect_exit, struct sock *sk, struct sockaddr *uaddr, int addr_len, int ret)
{
	(void)uaddr;
	(void)addr_len;
	finish_connect(sk, ret);
	return 0;
}

/* The accepted socket is the return value, so this is fexit. */
SEC("fexit/inet_csk_accept")
int BPF_PROG(inet_csk_accept_exit, struct sock *sk, int flags, int *err, _Bool kern, struct sock *newsk)
{
	struct event e;
	__u64 cg;

	(void)sk;
	(void)flags;
	(void)err;
	(void)kern;
	if (!newsk)
		return 0;
	cg = bpf_get_current_cgroup_id();
	if (!allowed(cg))
		return 0;
	__builtin_memset(&e, 0, sizeof(e));
	e.kind = EVT_ACCEPT;
	e.cgroup_id = cg;
	e.pid = bpf_get_current_pid_tgid() >> 32;
	bpf_get_current_comm(e.comm, sizeof(e.comm));
	read_sock(newsk, &e.local);
	emit(&e);
	return 0;
}

SEC("fentry/tcp_close")
int BPF_PROG(tcp_close_enter, struct sock *sk, long timeout)
{
	struct event e;
	__u64 cg;

	(void)timeout;
	cg = bpf_get_current_cgroup_id();
	if (!allowed(cg))
		return 0;
	__builtin_memset(&e, 0, sizeof(e));
	e.kind = EVT_CLOSE;
	e.cgroup_id = cg;
	e.pid = bpf_get_current_pid_tgid() >> 32;
	read_sock(sk, &e.local);
	bpf_map_delete_elem(&watched, &e.local);
	emit(&e);
	return 0;
}

static __always_inline int read_ct(struct nf_conn *ct, int dir, struct tuple_key *t)
{
	__u16 l3;
	__be16 sport;
	__be16 dport;

	__builtin_memset(t, 0, sizeof(*t));
	if (dir == 0) {
		l3 = BPF_CORE_READ(ct, tuplehash[0].tuple.src.l3num);
		sport = BPF_CORE_READ(ct, tuplehash[0].tuple.src.u.tcp.port);
		dport = BPF_CORE_READ(ct, tuplehash[0].tuple.dst.u.tcp.port);
		t->sport = __builtin_bswap16(sport);
		t->dport = __builtin_bswap16(dport);
		if (l3 == AF_INET) {
			__be32 s = BPF_CORE_READ(ct, tuplehash[0].tuple.src.u3.ip);
			__be32 d = BPF_CORE_READ(ct, tuplehash[0].tuple.dst.u3.ip);

			t->family = 4;
			__builtin_memcpy(t->saddr, &s, 4);
			__builtin_memcpy(t->daddr, &d, 4);
			return 0;
		}
		if (l3 == AF_INET6) {
			BPF_CORE_READ_INTO(&t->saddr, ct, tuplehash[0].tuple.src.u3.ip6);
			BPF_CORE_READ_INTO(&t->daddr, ct, tuplehash[0].tuple.dst.u3.ip6);
			t->family = 6;
			return 0;
		}
		return -1;
	}
	l3 = BPF_CORE_READ(ct, tuplehash[1].tuple.src.l3num);
	sport = BPF_CORE_READ(ct, tuplehash[1].tuple.src.u.tcp.port);
	dport = BPF_CORE_READ(ct, tuplehash[1].tuple.dst.u.tcp.port);
	t->sport = __builtin_bswap16(sport);
	t->dport = __builtin_bswap16(dport);
	if (l3 == AF_INET) {
		__be32 s = BPF_CORE_READ(ct, tuplehash[1].tuple.src.u3.ip);
		__be32 d = BPF_CORE_READ(ct, tuplehash[1].tuple.dst.u3.ip);

		t->family = 4;
		__builtin_memcpy(t->saddr, &s, 4);
		__builtin_memcpy(t->daddr, &d, 4);
		return 0;
	}
	if (l3 == AF_INET6) {
		BPF_CORE_READ_INTO(&t->saddr, ct, tuplehash[1].tuple.src.u3.ip6);
		BPF_CORE_READ_INTO(&t->daddr, ct, tuplehash[1].tuple.dst.u3.ip6);
		t->family = 6;
		return 0;
	}
	return -1;
}

/* One hash lookup, then return. This runs once per NAT mapping, not per packet.
 * A miss means the flow is not from an allowlisted connect in progress.
 */
SEC("fexit/nf_nat_setup_info")
int BPF_PROG(nf_nat_setup_info_exit, struct nf_conn *ct, void *range, int maniptype, unsigned int ret)
{
	__u32 tid = (__u32)bpf_get_current_pid_tgid();
	struct tuple_key orig;
	struct tuple_key reply;
	struct event e;
	int known;

	(void)range;
	(void)maniptype;
	(void)ret;
	if (!ct)
		return 0;
	if (read_ct(ct, 0, &orig) != 0)
		return 0;
	known = bpf_map_lookup_elem(&inflight, &tid) != 0;
	if (!known && bpf_map_lookup_elem(&watched, &orig) == 0)
		return 0;
	if (read_ct(ct, 1, &reply) != 0)
		return 0;
	__builtin_memset(&e, 0, sizeof(e));
	e.kind = EVT_NAT;
	e.local = orig;
	e.reply = reply;
	if (known) {
		e.cgroup_id = bpf_get_current_cgroup_id();
		e.pid = bpf_get_current_pid_tgid() >> 32;
	}
	emit(&e);
	return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
