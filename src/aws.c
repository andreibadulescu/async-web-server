// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"

/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;

/* epoll event structure */
static struct epoll_event ev_epoll;
static struct epoll_event events[MAX_CONNECTIONS];

/* async io context structure */
static io_context_t ctx;

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;
	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the reply header. */
	DIE(conn == NULL, "prepare_send_reply_header: null_ptr");

	dprintf("preparing header...\n");

	struct stat st;
	int rc = fstat(conn->fd, &st);

	DIE(rc < 0, "prepare_send_reply_header: fstat");

	conn->file_size = st.st_size;

	memset(conn->send_buffer, 0, BUFSIZ);
	rc = sprintf(conn->send_buffer, RESPONSE_200, (int)conn->file_size);
	DIE(rc < 0, "prepare_send_reply_header: sprintf");

	conn->send_len = rc;
	conn->send_pos = 0;
	conn->state = STATE_SENDING_HEADER;
}

static void connection_prepare_send_404(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the 404 header. */
	DIE(conn == NULL, "prepare_send_404: null_ptr");

	close(conn->fd);
	close(conn->eventfd);
	memset(conn->send_buffer, 0, BUFSIZ);
	strcpy(conn->send_buffer, RESPONSE_404);
	conn->send_len = strlen(RESPONSE_404);
	conn->send_pos = 0;
	conn->state = STATE_404_SENT;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* TODO: Get resource type depending on request path/filename. Filename should
	 * point to the static or dynamic folder.
	 */
	DIE(conn == NULL, "get_resource_type: null_ptr");

	if (strstr(conn->request_path, "static"))
		return RESOURCE_TYPE_STATIC;

	if (strstr(conn->request_path, "dynamic"))
		return RESOURCE_TYPE_DYNAMIC;

	return RESOURCE_TYPE_NONE;
}

struct connection *connection_create(int sockfd)
{
	/* TODO: Initialize connection structure on given socket. */
	DIE(sockfd < 0, "create: invalid_sockfd");

	struct connection *conn = malloc(sizeof(struct connection));

	DIE(conn == NULL, "create: malloc");
	memset(conn, 0, sizeof(struct connection));

	conn->sockfd = sockfd;
	conn->state = STATE_INITIAL;

	conn->ctx = ctx;
	*conn->piocb = &conn->iocb;

	return conn;
}

void connection_start_async_io(struct connection *conn)
{
	/* TODO: Start asynchronous operation (read from file).
	 * Use io_submit(2) & friends for reading data asynchronously.
	 */
	DIE(conn == NULL, "start_async_io: null_ptr");

	conn->eventfd = eventfd(0, EFD_NONBLOCK);
	DIE(conn->eventfd < 0, "start_async_io: eventfd");

	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, BUFSIZ, conn->file_pos);
	io_set_eventfd(&conn->iocb, conn->eventfd);

	int rc = io_submit(conn->ctx, 1, conn->piocb);
	//DIE(rc > 0, "connection_start_async_io: io_submit");

	rc = epoll_ctl(epollfd, EPOLL_CTL_DEL, conn->sockfd, NULL);
	DIE(rc < 0, "start_async_io: epoll_ctl");

	memset(&ev_epoll, 0, sizeof(ev_epoll));
	ev_epoll.events = EPOLLIN;
	ev_epoll.data.ptr = conn;
	rc = epoll_ctl(epollfd, EPOLL_CTL_ADD, conn->eventfd, &ev_epoll);
	DIE(rc < 0, "start_async_io: epoll_ctl");

	conn->state = STATE_ASYNC_ONGOING;
}

void connection_remove(struct connection *conn)
{
	/* TODO: Remove connection handler. */
	DIE(conn == NULL, "remove: null_ptr");
	int rc = epoll_ctl(epollfd, EPOLL_CTL_DEL, conn->sockfd, NULL);

	DIE(rc < 0, "remove: epoll_ctl");
	close(conn->sockfd);
	free(conn);
}

void handle_new_connection(void)
{
	/* TODO: Handle a new connection request on the server socket. */
	int rc;
	struct sockaddr_in addr;
	socklen_t addrlen = sizeof(addr);

	/* TODO: Accept new connection. */
	int sockfd = accept(listenfd, (struct sockaddr *)&addr, &addrlen);

	if (sockfd < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK)
			return;

		DIE(sockfd == -1, "new_connection: accept");
	}

	/* TODO: Set socket to be non-blocking. */
	rc = fcntl(sockfd, F_SETFL, (fcntl(sockfd, F_GETFL) | O_NONBLOCK));
	DIE(rc == -1, "new_connection: fnctl");

	/* TODO: Instantiate new connection handler. */
	struct connection *conn = connection_create(sockfd);

	/* TODO: Add socket to epoll. */
	memset(&ev_epoll, 0, sizeof(ev_epoll));
	ev_epoll.events = EPOLLIN;
	ev_epoll.data.ptr = conn;

	rc = epoll_ctl(epollfd, EPOLL_CTL_ADD, sockfd, &ev_epoll);
	DIE(rc == -1, "new_connection:epoll_ctl");

	/* TODO: Initialize HTTP_REQUEST parser. */
	http_parser_init(&conn->request_parser, HTTP_REQUEST);
	conn->request_parser.data = conn;
}

void receive_data(struct connection *conn)
{
	/* TODO: Receive message on socket.
	 * Store message in recv_buffer in struct connection.
	 */

	DIE(conn == NULL, "data: null_ptr");
	int rc;

	rc = recv(conn->sockfd, conn->recv_buffer, BUFSIZ, 0);

	// check for errors / no data recv
	if (rc < 0) {
		conn->state = STATE_SENDING_404;
		return;
	}

	conn->recv_len = rc;

	// check header
	if (parse_header(conn) < 0) {
		conn->state = STATE_SENDING_404;
		return;
	}

	// check file
	if (connection_open_file(conn) < 0) {
		conn->state = STATE_SENDING_404;
		return;
	}

	// successful receive
	conn->state = STATE_REQUEST_RECEIVED;

	memset(&ev_epoll, 0, sizeof(ev_epoll));
	ev_epoll.events = EPOLLOUT;
	ev_epoll.data.ptr = conn;

	rc = epoll_ctl(epollfd, EPOLL_CTL_MOD, conn->sockfd, &ev_epoll);
	DIE(rc < 0, "data: epoll_ctl");
}

int connection_open_file(struct connection *conn)
{
	/* TODO: Open file and update connection fields. */
	DIE(conn == NULL, "open_file: null_ptr");

	// getting resource type
	conn->res_type = connection_get_resource_type(conn);
	if (conn->res_type == -1)
		return -1;

	// building path
	char *path;
	char *givenPath = conn->request_path;

	if (conn->res_type == RESOURCE_TYPE_STATIC) {
		path = AWS_ABS_STATIC_FOLDER;
		givenPath += 8;
		strcat(givenPath, "dat");
	} else {
		path = AWS_ABS_DYNAMIC_FOLDER;
		givenPath += 9;
		strcat(givenPath, ".dat");
	}

	strcpy(conn->filename, path);
	strcat(conn->filename, givenPath);

	dprintf("%s\n", conn->filename);

	// opening file
	conn->fd = open(conn->filename, O_RDONLY);
	if (conn->fd < 0)
		return -1;

	return 0;
}

void connection_complete_async_io(struct connection *conn)
{
	/* TODO: Complete asynchronous operation; operation returns successfully.
	 * Prepare socket for sending.
	 */
	DIE(conn == NULL, "complete_async_io: null_ptr");

	uint64_t val;
	struct io_event ev;
	int rc = read(conn->eventfd, &val, sizeof(val));

	if (rc < 0) {
		conn->state = STATE_SENDING_404;
		return;
	}

	memset(&ev, 0, sizeof(struct io_event));
	rc = io_getevents(conn->ctx, 1, 1, &ev, NULL);
	if (rc < 0) {
		conn->state = STATE_SENDING_404;
		return;
	}

	long read_len = (long) ev.res;

	if (read_len < 0) {
		conn->state = STATE_SENDING_404;
		return;
	}

	rc = epoll_ctl(epollfd, EPOLL_CTL_DEL, conn->eventfd, NULL);
	DIE(rc < 0, "complete_async_io: epoll_ctl");
	close(conn->eventfd);

	conn->send_len = read_len;
	conn->file_pos += read_len;
	conn->send_pos = 0;

	conn->state = STATE_SENDING_DATA;

	memset(&ev_epoll, 0, sizeof(ev_epoll));
	ev_epoll.events = EPOLLOUT;
	ev_epoll.data.ptr = conn;
	rc = epoll_ctl(epollfd, EPOLL_CTL_ADD, conn->sockfd, &ev_epoll);
	DIE(rc < 0, "complete_async_io: epoll_ctl");
}

int parse_header(struct connection *conn)
{
	/* TODO: Parse the HTTP header and extract the file path. */
	/* Use mostly null settings except for on_path callback. */
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};

	DIE(conn == NULL, "header: null_ptr");
	return http_parser_execute(&conn->request_parser, &settings_on_path, conn->recv_buffer, conn->recv_len);
}

enum connection_state connection_send_static(struct connection *conn)
{
	/* TODO: Send static data using sendfile(2). */
	DIE(conn == NULL, "send_static: null_ptr");

	off_t offset = conn->file_pos;
	int rc = sendfile(conn->sockfd, conn->fd, &offset, conn->file_size - conn->file_pos);

	if (rc < 0) {
		if (errno == EAGAIN)
			return STATE_SENDING_DATA;

		dprintf("%d sendfile error; path %s\n", errno, conn->filename);
		return STATE_CONNECTION_CLOSED;

	}

	//if (rc == 0)
	//	return STATE_DATA_SENT;

	conn->file_pos = offset;
	return STATE_SENDING_DATA;
}

int connection_send_data(struct connection *conn)
{
	/* May be used as a helper function. */
	/* TODO: Send as much data as possible from the connection send buffer.
	 * Returns the number of bytes sent or -1 if an error occurred
	 */
	DIE(conn == NULL, "send_data: null_ptr");

	int sent_bytes = 0;

	while (conn->send_pos < conn->send_len) {
		int rc = send(conn->sockfd, conn->send_buffer + conn->send_pos, conn->send_len - conn->send_pos, 0);

		if (rc <= 0) {
			if (errno == EAGAIN || rc == 0)
				break;

			conn->state = STATE_CONNECTION_CLOSED;
			return -1;
		}

		conn->send_pos += (size_t)rc;
		sent_bytes += rc;
	}

	return sent_bytes;
}

int connection_send_dynamic(struct connection *conn)
{
	/* TODO: Read data asynchronously.
	 * Returns 0 on success and -1 on error.
	 */
	connection_start_async_io(conn);
	return 0;
}

void handle_input(struct connection *conn)
{
	/* TODO: Handle input information: may be a new message or notification of
	 * completion of an asynchronous I/O operation.
	 */
	DIE(conn == NULL, "input: null_ptr");

	switch (conn->state) {
	case STATE_INITIAL:
		receive_data(conn);
		break;

	case STATE_SENDING_404:
		connection_prepare_send_404(conn);
		break;

	case STATE_404_SENT:
		connection_send_data(conn);
		conn->state = STATE_CONNECTION_CLOSED;
		break;

	case STATE_ASYNC_ONGOING:
		connection_complete_async_io(conn);
		break;

	case STATE_SENDING_DATA:
		break;

	case STATE_DATA_SENT:
		break;

	case STATE_CONNECTION_CLOSED:
		connection_remove(conn);
		break;

	default:
		printf("shouldn't get here %d\n", conn->state);
	}
}

void handle_output(struct connection *conn)
{
	/* TODO: Handle output information: may be a new valid requests or notification of
	 * completion of an asynchronous I/O operation or invalid requests.
	 */
	DIE(conn == NULL, "output: null_ptr");

	switch (conn->state) {
	case STATE_REQUEST_RECEIVED:
		connection_prepare_send_reply_header(conn);
		break;

	case STATE_SENDING_HEADER:
		if (connection_send_data(conn) < 0) {
			conn->state = STATE_SENDING_404;
			break;
		}

		dprintf("STATE_SENDING_HEADER\n");

		if (conn->send_pos >= conn->send_len)
			conn->state = STATE_SENDING_DATA;

		break;

	case STATE_SENDING_404:
		connection_prepare_send_404(conn);
		break;

	case STATE_404_SENT:
		connection_send_data(conn);
		conn->state = STATE_CONNECTION_CLOSED;
		break;

	case STATE_SENDING_DATA:
		if (conn->res_type == RESOURCE_TYPE_STATIC) {
			conn->state = connection_send_static(conn);
		} else if (conn->res_type == RESOURCE_TYPE_DYNAMIC) {
			if (connection_send_data(conn) < 0) {
				conn->state = STATE_CONNECTION_CLOSED;
				break;
			}

			if (conn->send_pos >= conn->send_len) {
				if (conn->file_pos < conn->file_size)
					connection_start_async_io(conn);
				else
					conn->state = STATE_DATA_SENT;
			}
		} else {
			conn->state = STATE_SENDING_404;
		}
		break;

	case STATE_ASYNC_ONGOING:
		//connection_complete_async_io(conn);
		//connection_start_async_io(conn);
		break;

	case STATE_CONNECTION_CLOSED:
		connection_remove(conn);
		break;

	case STATE_DATA_SENT:
		connection_remove(conn);
		break;

	case STATE_INITIAL:
		ERR("What am I here?\n");
		break;

	case STATE_RECEIVING_DATA:
		ERR("Who am I here?\n");
		break;

	case STATE_HEADER_SENT:
		ERR("Why am I here?\n");
		break;

	default:
		ERR("Unexpected state\n");
		exit(1);
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	/* TODO: Handle new client. There can be input and output connections.
	 * Take care of what happened at the end of a connection.
	 */

	DIE(conn == NULL, "client: null_ptr");

	if (event & EPOLLIN)
		handle_input(conn);

	if (event & EPOLLOUT)
		handle_output(conn);

	if (event & (EPOLLERR | EPOLLHUP) && !(event & (EPOLLIN | EPOLLOUT)))
		connection_remove(conn);
}

int main(void)
{
	int rc;

	/* TODO: Initialize asynchronous operations. */
	memset(&ctx, 0, sizeof(ctx));
	rc = io_setup(MAX_CONNECTIONS, &ctx);
	DIE(rc != 0, "m: io_setup");

	/* TODO: Initialize multiplexing. */
	epollfd = epoll_create1(0);
	DIE(epollfd == -1, "m: epoll_create1");

	/* TODO: Create server socket. */
	listenfd = socket(AF_INET, SOCK_STREAM, 0);
	DIE(listenfd == -1, "m: socket");

	rc = fcntl(listenfd, F_SETFL, (fcntl(listenfd, F_GETFL) | O_NONBLOCK));
	DIE(rc == -1, "m: fnctl");

	struct sockaddr_in addr;

	addr.sin_family = AF_INET;
	addr.sin_addr.s_addr = inet_addr("127.0.0.1");
	addr.sin_port = htons(AWS_LISTEN_PORT);

	rc = bind(listenfd, (struct sockaddr *)&addr, sizeof(addr));
	DIE(rc == -1, "m: bind");

	rc = listen(listenfd, MAX_BACKLOG);
	DIE(rc == -1, "m: listen");

	/* TODO: Add server socket to epoll object*/
	memset(&ev_epoll, 0, sizeof(ev_epoll));
	ev_epoll.events = EPOLLIN;
	ev_epoll.data.fd = listenfd;

	rc = epoll_ctl(epollfd, EPOLL_CTL_ADD, listenfd, &ev_epoll);
	DIE(rc == -1, "m: epoll_ctl");

	/* Uncomment the following line for debugging. */
	// dlog(LOG_INFO, "Server waiting for connections on port %d\n", AWS_LISTEN_PORT);

	/* server main loop */
	while (1) {
		/* TODO: Wait for events. */
		int nfds = epoll_wait(epollfd, events, MAX_CONNECTIONS, -1);

		DIE(nfds == -1, "m: server_loop: epoll_wait");

		/* TODO: Switch event types; consider
		 *   - new connection requests (on server socket)
		 *   - socket communication (on connection sockets)
		 */

		for (int i = 0; i < nfds; i++) {
			if (events[i].data.fd == listenfd)
				handle_new_connection();
			else
				handle_client(events[i].events, events[i].data.ptr);
		}
	}

	close(listenfd);
	close(epollfd);
	return 0;
}
