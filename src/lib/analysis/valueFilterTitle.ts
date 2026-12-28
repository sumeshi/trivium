import { formatCount } from "../utils/formatCount.ts";

/** Keep full values out of the DOM until the filter is hovered or focused. */
export function valueFilterTitle(count: number, label: () => string) {
  return ({ currentTarget: button }: Event & { currentTarget: HTMLButtonElement }) => {
    if (!button.matches(":hover, :focus")) button.removeAttribute("title");
    else if (!button.title) button.title = `Filter by ${label()} (${formatCount(count, "row")})`;
  };
}
