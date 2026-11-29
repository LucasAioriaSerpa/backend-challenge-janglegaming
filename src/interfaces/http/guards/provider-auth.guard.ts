import {
  type CanActivate,
  type ExecutionContext,
  ForbiddenException,
  Inject,
  Injectable,
  UnauthorizedException,
} from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import type { ProviderIdentityPort } from '../../../application/ports/provider-identity.port';
import { DI_TOKENS } from '../../../infrastructure/config/di-tokens';
import { IS_PUBLIC_KEY } from '../decorators/public.decorator';
import type { HttpRequestWithContext } from '../middleware/correlation-id.middleware';

@Injectable()
export class ProviderAuthGuard implements CanActivate {
  public constructor(
    @Inject(Reflector)
    private readonly reflector: Reflector,
    @Inject(DI_TOKENS.PROVIDER_IDENTITY_PORT)
    private readonly providerIdentityPort: ProviderIdentityPort,
  ) {}

  public async canActivate(context: ExecutionContext): Promise<boolean> {
    const isPublic = this.reflector.getAllAndOverride<boolean>(IS_PUBLIC_KEY, [
      context.getHandler(),
      context.getClass(),
    ]);

    if (isPublic) {
      return true;
    }

    const request = context.switchToHttp().getRequest<HttpRequestWithContext>();
    const rawAuth = request.headers['authorization'];
    const authorizationHeader = Array.isArray(rawAuth) ? rawAuth[0] : rawAuth;

    const paramProviderId = request.params?.providerId;
    const bodyProviderId =
      typeof request.body === 'object' &&
      request.body !== null &&
      !Array.isArray(request.body) &&
      typeof (request.body as Record<string, unknown>).providerId === 'string'
        ? ((request.body as Record<string, unknown>).providerId as string)
        : undefined;

    const providerIdHint = paramProviderId ?? bodyProviderId;

    const identity = await this.providerIdentityPort.resolveIdentity({
      authorizationHeader,
      providerIdHint,
    });

    request.providerIdentity = identity;

    if (!identity.authenticated) {
      throw new UnauthorizedException({
        code: 'UNAUTHORIZED',
        message: 'Missing or invalid provider authentication token',
      });
    }

    if (
      identity.providerId !== null &&
      providerIdHint !== undefined &&
      identity.providerId !== providerIdHint
    ) {
      throw new ForbiddenException({
        code: 'FORBIDDEN_PROVIDER',
        message: 'Authenticated provider does not match requested providerId',
      });
    }

    return true;
  }
}
