import type { RequestHandler } from './$types';
import { API_KEY, API_URL } from "$app/env/private";

const handleProxy: RequestHandler = async ({ params, request, url, fetch }) => {
	const targetUrl = `${API_URL}/${params.path}${url.search}`;
    console.log(targetUrl);

	const headers = new Headers(request.headers);
	headers.delete('host');
	headers.set('Authorization', `Bearer ${API_KEY}`);

	const response = await fetch(targetUrl, {
		method: request.method,
		headers,
		// @ts-expect-error: duplex is required in Node when streaming request bodies
		duplex: 'half'
	});

	const responseHeaders = new Headers(response.headers);
	responseHeaders.delete('content-encoding');
	responseHeaders.delete('content-length');

	return new Response(response.body, {
		status: response.status,
		statusText: response.statusText,
		headers: responseHeaders
	});
};

export const GET = handleProxy;