import { MainLayout } from '@/layouts/MainLayout';
import { createRootRoute } from '@tanstack/react-router';

function Root() {
  return (
    <MainLayout>
    </MainLayout>
  );
}

export const Route = createRootRoute({
  component: Root,
});
