import { Injectable, Logger } from '@nestjs/common';
import { ProxyAgent } from 'undici';
import { Readable } from 'node:stream';
import { isEmpty, isNil, isObjectLike, isString } from 'lodash-es';
import type { GeminiRequest, GeminiResponse } from '../interfaces/request-interfaces';
import type { GeminiInternalRequest } from '../../../../lib/antigravity/types';
import { getServerConfig } from '../../../server-config';
import { resolveRequestUserAgent } from '../request-user-agent';
import { UpstreamRequestError } from './upstream-error';

@Injectable()
export class GeminiClient {
  private readonly logger = new Logger(GeminiClient.name);
  // Default to v1beta for most features
  private readonly baseUrl = 'https://generativelanguage.googleapis.com/v1beta';
  private readonly defaultInternalBaseUrls = [
    'https://cloudcode-pa.googleapis.com/v1internal',
    'https://daily-cloudcode-pa.googleapis.com/v1internal',
  ];

  // Connection pooling is handled by global dispatcher, but we use ProxyAgent for upstream proxies

  async streamGenerate(
    model: string,
    content: GeminiRequest,
    accessToken: string,
    upstreamProxyUrl?: string,
  ): Promise<NodeJS.ReadableStream> {
    const url = `${this.baseUrl}/models/${model}:streamGenerateContent?alt=sse`;
    const dispatcher = this.resolveUpstreamProxyAgent(upstreamProxyUrl);

    try {
      const response = await fetch(url, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${accessToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(content),
        dispatcher: dispatcher as any,
        signal: AbortSignal.timeout(60000),
      } as any);

      if (!response.ok) {
        throw await this.buildUpstreamError(response, 'stream-generate');
      }

      if (!response.body) {
        throw new Error('Response body is empty');
      }

      return Readable.fromWeb(response.body as any);
    } catch (error) {
      if (error instanceof UpstreamRequestError) throw error;
      throw this.toCleanError(error);
    }
  }

  async generate(
    model: string,
    content: GeminiRequest,
    accessToken: string,
    upstreamProxyUrl?: string,
  ): Promise<GeminiResponse> {
    const url = `${this.baseUrl}/models/${model}:generateContent`;
    const dispatcher = this.resolveUpstreamProxyAgent(upstreamProxyUrl);

    try {
      const response = await fetch(url, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${accessToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(content),
        dispatcher: dispatcher as any,
        signal: AbortSignal.timeout(60000),
      } as any);

      if (!response.ok) {
        throw await this.buildUpstreamError(response, 'generate');
      }

      return (await response.json()) as GeminiResponse;
    } catch (error) {
      if (error instanceof UpstreamRequestError) throw error;
      throw this.toCleanError(error);
    }
  }

  // --- Internal Gateway API Support ---

  async streamGenerateInternal(
    body: GeminiInternalRequest,
    accessToken: string,
    upstreamProxyUrl?: string,
    extraHeaders?: Record<string, string>,
  ): Promise<NodeJS.ReadableStream> {
    const res = await this.executeRequestWithEndpointFailover(
      ':streamGenerateContent?alt=sse',
      body,
      accessToken,
      upstreamProxyUrl,
      'stream-generate',
      extraHeaders,
    );

    if (!res.body) {
      throw new Error('Response body is empty');
    }

    return Readable.fromWeb(res.body as any);
  }

  async generateInternal(
    body: GeminiInternalRequest,
    accessToken: string,
    upstreamProxyUrl?: string,
    extraHeaders?: Record<string, string>,
  ): Promise<GeminiResponse> {
    const response = await this.executeRequestWithEndpointFailover(
      ':generateContent',
      body,
      accessToken,
      upstreamProxyUrl,
      'generate-content',
      extraHeaders,
    );
    const payload = (await response.json()) as any;
    if (isObjectLike(payload) && 'response' in payload) {
      return payload.response as GeminiResponse;
    }
    return payload as GeminiResponse;
  }

  private getInternalBaseUrls(): string[] {
    const fromEnv =
      process.env.PROXY_INTERNAL_BASE_URLS ?? process.env.ANTIGRAVITY_INTERNAL_BASE_URLS;
    const configuredBaseUrls = fromEnv
      ?.split(',')
      .map((item) => item.trim())
      .filter(Boolean);

    if (configuredBaseUrls && configuredBaseUrls.length > 0) {
      return configuredBaseUrls.map((url) => url.replace(/\/+$/, ''));
    }

    return this.defaultInternalBaseUrls.map((url) => url.replace(/\/+$/, ''));
  }

  private getInternalTimeoutMs(): number {
    const config = getServerConfig();
    const timeoutSeconds = config?.request_timeout ?? 60;
    return Math.max(1, timeoutSeconds) * 1000;
  }

  private shouldFailoverToNextEndpoint(status: number): boolean {
    // Permanent auth errors should fail fast for current token.
    if (status === 401 || status === 403) {
      return false;
    }

    return status === 408 || status === 429 || status >= 500;
  }

  private async executeRequestWithEndpointFailover(
    path: string,
    body: GeminiInternalRequest,
    accessToken: string,
    upstreamProxyUrl: string | undefined,
    operation: string,
    extraHeaders?: Record<string, string>,
  ): Promise<Response> {
    const baseUrls = this.getInternalBaseUrls();
    const timeout = this.getInternalTimeoutMs();
    const requestUserAgent = await resolveRequestUserAgent();
    const dispatcher = this.resolveUpstreamProxyAgent(upstreamProxyUrl);
    let lastError: any = null;

    for (let index = 0; index < baseUrls.length; index++) {
      const baseUrl = baseUrls[index];
      const url = `${baseUrl}${path}`;

      try {
        const response = await fetch(url, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${accessToken}`,
            'Content-Type': 'application/json',
            'User-Agent': requestUserAgent,
            ...(extraHeaders ?? {}),
          },
          body: JSON.stringify(body),
          dispatcher: dispatcher as any,
          signal: AbortSignal.timeout(timeout),
        } as any);

        if (response.ok) {
          return response;
        }

        const hasNextEndpoint = index < baseUrls.length - 1;
        if (!hasNextEndpoint || !this.shouldFailoverToNextEndpoint(response.status)) {
          throw await this.buildUpstreamError(response, operation);
        }

        this.logger.warn(
          `[${operation}] request failed with status ${response.status} at ${baseUrl}; trying next endpoint.`,
        );
      } catch (error) {
        if (error instanceof UpstreamRequestError) throw error;
        lastError = error;
        const hasNextEndpoint = index < baseUrls.length - 1;
        if (!hasNextEndpoint) {
          throw this.toCleanError(error);
        }
      }
    }

    throw this.toCleanError(lastError);
  }

  private async buildUpstreamError(response: Response, operation: string): Promise<UpstreamRequestError> {
    const status = response.status;
    const headers = Object.fromEntries(response.headers.entries());
    const bodyText = await response.text();
    const errorData = this.tryParseJson(bodyText);

    const upstreamMessage = this.extractUpstreamErrorMessage(errorData) || bodyText;

    this.logger.error(`[${operation}] upstream request error: ${status} - ${bodyText.substring(0, 500)}`);

    return new UpstreamRequestError({
      message: upstreamMessage,
      status,
      headers: {
        retryAfter: this.extractRetryAfterHeader(headers),
      },
      body: bodyText,
    });
  }

  private resolveUpstreamProxyAgent(upstreamProxyUrl?: string): ProxyAgent | undefined {
    const config = getServerConfig();
    const configuredProxyUrl =
      upstreamProxyUrl ||
      (config?.upstream_proxy?.enabled && config.upstream_proxy.url ? config.upstream_proxy.url : '');

    if (!configuredProxyUrl) {
      return undefined;
    }

    try {
      return new ProxyAgent(configuredProxyUrl);
    } catch {
      this.logger.warn(`Upstream proxy URL is invalid: ${configuredProxyUrl}`);
      return undefined;
    }
  }

  private tryParseJson(value: string): unknown {
    try {
      return JSON.parse(value);
    } catch {
      return null;
    }
  }

  private extractUpstreamErrorMessage(responseData: unknown): string | null {
    if (!isObjectLike(responseData)) {
      return null;
    }

    const errorRecord = (responseData as { error?: unknown }).error;
    if (isObjectLike(errorRecord)) {
      const message = (errorRecord as { message?: unknown }).message;
      if (isString(message) && !isEmpty(message.trim())) {
        return message.trim();
      }
    }

    const message = (responseData as { message?: unknown }).message;
    if (isString(message) && !isEmpty(message.trim())) {
      return message.trim();
    }

    return null;
  }

  private toCleanError(error: any): Error {
    const message = error instanceof Error ? error.message : String(error);
    return new Error(message);
  }

  private extractRetryAfterHeader(headers: unknown): string | undefined {
    if (!isObjectLike(headers)) {
      return undefined;
    }

    const retryAfter = (headers as Record<string, unknown>)['retry-after'];
    if (isString(retryAfter) && !isEmpty(retryAfter.trim())) {
      return retryAfter.trim();
    }
    if (Array.isArray(retryAfter) && retryAfter.length > 0) {
      const first = retryAfter[0];
      if (isString(first) && !isEmpty(first.trim())) {
        return first.trim();
      }
    }
    return undefined;
  }

  /**
   * Safely stringify an object, handling circular references
   */
  private safeStringify(obj: unknown): string {
    if (isNil(obj)) {
      return String(obj);
    }
    try {
      const seen = new WeakSet();
      return JSON.stringify(obj, (key, value) => {
        if (isObjectLike(value)) {
          if (seen.has(value)) return '[Circular]';
          seen.add(value);
        }
        return value;
      });
    } catch {
      return '[Unserializable]';
    }
  }
}
