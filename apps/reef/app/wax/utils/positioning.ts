import type { Menu } from '@base-ui/react/menu'

export type PositionAlign = NonNullable<Menu.Positioner.Props['align']>
export type PositionSide = Extract<
  NonNullable<Menu.Positioner.Props['side']>,
  'bottom' | 'left' | 'right' | 'top'
>

export interface PositioningProps {
  align?: PositionAlign
  alignOffset?: number
  side?: PositionSide
  sideOffset?: number
}
